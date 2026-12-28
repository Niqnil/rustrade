//! Hyperliquid Execution Client Integration Tests
//!
//! These tests require a funded Hyperliquid testnet account.
//!
//! # Prerequisites
//!
//! 1. Hyperliquid testnet account with mock USDC (claim at app.hyperliquid-testnet.xyz/drip)
//! 2. Environment variables set (see .env.template):
//!    - HYPERLIQUID_PRIVATE_KEY: Wallet private key (hex)
//!    - HYPERLIQUID_TESTNET=true
//!
//! # Running
//!
//! ```bash
//! # Load env vars from .env (optional, or export manually)
//! source .env
//!
//! # Run all Hyperliquid integration tests
//! cargo test --test hyperliquid_execution --features hyperliquid -- --ignored
//!
//! # Run specific test
//! cargo test --test hyperliquid_execution --features hyperliquid test_connection -- --ignored
//! ```
//!
//! Tests are marked `#[ignore]` to avoid CI failures without testnet connectivity.
//!
//! # Mainnet Read-Only Test
//!
//! `test_mainnet_authentication` verifies mainnet connectivity using read-only operations.
//! Safe to run even with zero mainnet balance.

#![cfg(feature = "hyperliquid")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::{SignedDuration, Timestamp};
use rust_decimal_macros::dec;
use rustrade_execution::{
    client::{
        ExecutionClient, OrderStatusClient,
        hyperliquid::{HyperliquidClient, Network, config::HyperliquidConfig},
    },
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId, VenueOrderId},
        request::RequestOpen,
        state::{ActiveOrderState, InactiveOrderState, OrderState},
    },
};
use rustrade_instrument::{
    Side, asset::name::AssetNameExchange, exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use std::time::Duration;
use tokio_stream::StreamExt;
use tracing_subscriber::{EnvFilter, fmt};

fn init_logging() {
    let _ = fmt()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(tracing::Level::DEBUG.into())
                .from_env_lossy(),
        )
        .try_init();
}

fn test_config() -> HyperliquidConfig {
    HyperliquidConfig::from_env().expect(
        "HYPERLIQUID_PRIVATE_KEY env var required. Set HYPERLIQUID_TESTNET=true for testnet.",
    )
}

fn btc_instrument() -> InstrumentNameExchange {
    "BTC-USDC-PERP".into()
}

fn eth_instrument() -> InstrumentNameExchange {
    "ETH-USDC-PERP".into()
}

// ============================================================================
// Connection Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_connection() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "Integration tests must run on testnet"
    );

    println!("Wallet address: {}", config.wallet_address_hex());

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    assert_eq!(HyperliquidClient::EXCHANGE, ExchangeId::HyperliquidPerp);
    println!("Client wallet: {}", client.wallet_address());
    println!("Client created successfully");
}

/// Test mainnet authentication with read-only operations.
/// Uses the same wallet as testnet (which has zero mainnet balance).
/// Verifies EIP-712 signing works against mainnet API.
#[tokio::test]
#[ignore]
async fn test_mainnet_authentication() {
    init_logging();

    // Create mainnet config (override testnet setting)
    let private_key =
        std::env::var("HYPERLIQUID_PRIVATE_KEY").expect("HYPERLIQUID_PRIVATE_KEY env var required");
    let config = HyperliquidConfig::from_private_key(&private_key, Network::Mainnet)
        .expect("Invalid private key");

    assert_eq!(
        config.network,
        Network::Mainnet,
        "This test must run on mainnet"
    );
    println!("Mainnet wallet address: {}", config.wallet_address_hex());

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect to mainnet");

    // Read-only: fetch balances (will be 0 for test wallet)
    let assets: Vec<AssetNameExchange> = vec![];
    let result = client.fetch_balances(&assets).await;

    assert!(
        result.is_ok(),
        "Mainnet fetch_balances failed: {:?}",
        result.err()
    );

    let balances = result.unwrap();
    println!("Mainnet balances: {} asset(s)", balances.len());
    for balance in &balances {
        println!(
            "  {}: total={}, free={}",
            balance.asset, balance.balance.total, balance.balance.free
        );
    }

    println!("Mainnet authentication successful (read-only)");
}

// ============================================================================
// Account Snapshot Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_fetch_balances() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let assets: Vec<AssetNameExchange> = vec![];
    let result = client.fetch_balances(&assets).await;

    assert!(result.is_ok(), "fetch_balances failed: {:?}", result.err());

    let balances = result.unwrap();
    println!("Fetched {} balance(s)", balances.len());
    for balance in &balances {
        println!(
            "  {}: total={}, free={}",
            balance.asset, balance.balance.total, balance.balance.free
        );
    }

    assert!(!balances.is_empty(), "Expected at least USDC balance");
}

#[tokio::test]
#[ignore]
async fn test_account_snapshot() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let assets: Vec<AssetNameExchange> = vec![];
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let result = client.account_snapshot(&assets, &instruments).await;

    assert!(
        result.is_ok(),
        "account_snapshot failed: {:?}",
        result.err()
    );

    let snapshot = result.unwrap();
    println!("Exchange: {:?}", snapshot.exchange);
    println!("Balances: {}", snapshot.balances.len());
    for balance in &snapshot.balances {
        println!(
            "  {}: total={}, free={}",
            balance.asset, balance.balance.total, balance.balance.free
        );
    }
    println!(
        "Instruments with positions/orders: {}",
        snapshot.instruments.len()
    );
    for inst in &snapshot.instruments {
        println!(
            "  {}: orders={}, position={:?}",
            inst.instrument,
            inst.orders.len(),
            inst.position.quantity()
        );
    }
}

#[tokio::test]
#[ignore]
async fn test_account_snapshot_filtered() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let assets: Vec<AssetNameExchange> = vec![];
    let instruments = vec![btc_instrument(), eth_instrument()];

    let result = client.account_snapshot(&assets, &instruments).await;

    assert!(
        result.is_ok(),
        "account_snapshot failed: {:?}",
        result.err()
    );

    let snapshot = result.unwrap();
    println!("Filtered snapshot for BTC and ETH perps");
    println!("Instruments returned: {}", snapshot.instruments.len());
}

// ============================================================================
// Open Orders Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_fetch_open_orders() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instruments: Vec<InstrumentNameExchange> = vec![];
    let result = client.fetch_open_orders(&instruments).await;

    assert!(
        result.is_ok(),
        "fetch_open_orders failed: {:?}",
        result.err()
    );

    let orders = result.unwrap();
    println!("Open orders: {}", orders.len());
    for order in &orders {
        println!(
            "  {:?} {} {} @ {:?}",
            order.side, order.quantity, order.key.instrument, order.price
        );
    }
}

// ============================================================================
// Historical Trades Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_fetch_trades() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let since = Timestamp::now() - SignedDuration::from_hours(168);
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let result = client
        .fetch_trades(since, Timestamp::now(), &instruments)
        .await;

    assert!(result.is_ok(), "fetch_trades failed: {:?}", result.err());

    let read = result.unwrap();
    assert_eq!(read.resume, None, "the venue reads a span whole");
    let trades = read.trades;
    println!("Trades in last 7 days: {}", trades.len());
    for trade in trades.iter().take(10) {
        println!(
            "  {} {:?} {} {} @ {} (fee: {})",
            trade.time_exchange.strftime("%Y-%m-%d %H:%M:%S"),
            trade.side,
            trade.quantity,
            trade.instrument,
            trade.price,
            trade.fees.fees
        );
    }
}

/// A read whose span ends an hour past the present, as a fill-recovery read placed on the
/// venue's clock can: the venue must accept an end past its clock, and read the same fills as a
/// read ending now.
#[tokio::test]
#[ignore]
async fn test_fetch_trades_to_an_end_past_the_venues_clock() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let now = Timestamp::now();
    let since = now - SignedDuration::from_hours(168);
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let to_now = client
        .fetch_trades(since, now, &instruments)
        .await
        .expect("a read ending now");
    let ahead = client
        .fetch_trades(since, now + SignedDuration::from_hours(1), &instruments)
        .await
        .expect("a read ending an hour ahead");

    println!(
        "Trades to now: {}, to an hour ahead: {}",
        to_now.trades.len(),
        ahead.trades.len()
    );
    assert!(ahead.trades.len() >= to_now.trades.len());
}

// ============================================================================
// Order Lifecycle Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_place_and_cancel_limit_order() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");
    let order_cid = ClientOrderId::uuid();

    let order_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // Place a limit buy below market price (won't fill, but within 80% of market)
    // BTC ~$95k as of 2026, so $50k is ~47% below - within Hyperliquid's 80% limit
    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(50000.0)),
        dec!(0.001), // Minimum size
        OrderKind::Limit,
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing limit order: BUY 0.001 BTC-USDC-PERP @ $50,000 (won't fill)");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {}", open_state.id);

            // Wait a moment for order to be fully processed
            tokio::time::sleep(Duration::from_millis(500)).await;

            // Cancel the order
            let cancel_key = OrderKey {
                exchange: ExchangeId::HyperliquidPerp,
                instrument: &instrument,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(cancelled) => {
                    println!("Order canceled successfully!");
                    println!("  Cancelled at: {}", cancelled.time_exchange);
                }
                Err(e) => {
                    panic!("Cancel rejected: {:?}", e);
                }
            }
        }
        OrderState::Inactive(e) => {
            panic!("Order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// `fetch_ended_orders` omits a live order and an id the venue does not know, and reports a
/// cancelled order as cancelled, with nothing filled, under the key it was asked about.
#[tokio::test]
#[ignore]
async fn test_fetch_ended_orders_reports_a_cancelled_order() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");
    let key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: strategy.clone(),
        cid: ClientOrderId::uuid(),
    };
    let owned_key = OrderKey {
        exchange: key.exchange,
        instrument: instrument.clone(),
        strategy: strategy.clone(),
        cid: key.cid.clone(),
    };
    let unknown_key = OrderKey {
        cid: ClientOrderId::uuid(),
        ..owned_key.clone()
    };

    // Far below the market, so it rests.
    let response = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(50000.0)),
                dec!(0.001),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &response.state else {
        panic!("Order not resting: {:?}", response.state);
    };

    let live = client
        .fetch_ended_orders(&[owned_key.clone(), unknown_key.clone()])
        .await
        .expect("lookup failed");
    assert!(
        live.is_empty(),
        "a live order and an unknown id are omitted: {live:?}"
    );

    let cancelled = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key,
            state: rustrade_execution::order::request::RequestCancel {
                id: Some(open.id.clone()),
            },
        })
        .await;
    assert!(
        cancelled.state.is_ok(),
        "Cancel rejected: {:?}",
        cancelled.state
    );

    let ended = client
        .fetch_ended_orders(&[unknown_key, owned_key.clone()])
        .await
        .expect("lookup failed");
    println!("Ended: {ended:?}");
    assert_eq!(ended.len(), 1);
    assert_eq!(
        ended[0].key, owned_key,
        "reported under the key asked about"
    );
    let InactiveOrderState::Cancelled(cancelled) = &ended[0].state else {
        panic!("expected cancelled, got {:?}", ended[0].state);
    };
    assert_eq!(cancelled.filled_quantity, Some(dec!(0)));
}

/// Trade a builder-deployed (HIP-3) perpetual on testnet's `test` DEX, which settles in USDC:
/// place a resting order on `test:ABC-USDC-PERP`, find it under its client id in the open orders
/// and the snapshot, then cancel it. A perpetual on a DEX the client is not configured with is
/// refused before anything is sent.
#[tokio::test]
#[ignore]
async fn test_hip3_order_round_trip() {
    init_logging();

    let config = test_config().with_dexes(["test"]);
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = InstrumentNameExchange::from("test:ABC-USDC-PERP");
    let key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: StrategyId::new("test-strategy"),
        cid: ClientOrderId::uuid(),
    };

    // `test:ABC` has an oracle price of 1.0 and an empty book, so 12 at 0.9 rests, and clears the
    // venue's $10 minimum order value.
    let response = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(0.9)),
                dec!(12),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &response.state else {
        panic!("Order not resting: {:?}", response.state);
    };

    let listed = client
        .fetch_open_orders(std::slice::from_ref(&instrument))
        .await
        .expect("listing failed");
    assert!(
        listed.iter().any(|order| order.key.cid == key.cid),
        "the order is listed under its client id: {listed:?}"
    );

    let snapshot = client
        .account_snapshot(&[], std::slice::from_ref(&instrument))
        .await
        .expect("snapshot failed");
    println!("Balances: {:?}", snapshot.balances);
    let entry = snapshot
        .instruments
        .iter()
        .find(|entry| entry.instrument == instrument)
        .expect("the requested instrument is listed");
    assert!(entry.orders_complete);
    assert!(
        entry
            .orders
            .iter()
            .any(|order| order.order.key.cid == key.cid)
    );
    assert!(
        snapshot
            .balances
            .iter()
            .any(|balance| balance.asset.as_ref() == "USDC" && balance.balance.total > dec!(0)),
        "the default DEX's collateral is reported, wherever the account's mode holds it"
    );

    let cancelled = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key,
            state: rustrade_execution::order::request::RequestCancel {
                id: Some(open.id.clone()),
            },
        })
        .await;
    assert!(
        cancelled.state.is_ok(),
        "Cancel rejected: {:?}",
        cancelled.state
    );

    let unconfigured = InstrumentNameExchange::from("unit:ABC-USDC-PERP");
    let error = client
        .fetch_open_orders(std::slice::from_ref(&unconfigured))
        .await
        .expect_err("a DEX not configured is refused");
    assert!(
        matches!(
            error,
            rustrade_execution::error::ClientError::Api(
                rustrade_execution::error::ApiError::InstrumentInvalid(..)
            )
        ),
        "{error:?}"
    );
}

// ============================================================================
// Conditional Order Tests
// ============================================================================

/// Test that Stop orders require UUID-format client order ID.
#[tokio::test]
#[ignore]
async fn test_stop_order_requires_uuid_cid() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");

    // Use a non-UUID cid - should be rejected
    let non_uuid_cid = ClientOrderId::new(format!("test-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: strategy.clone(),
        cid: non_uuid_cid.clone(),
    };

    // Place a Stop order with non-UUID cid
    let request_open = RequestOpen::new(
        Side::Sell,
        None, // Market trigger - no limit price
        dec!(0.001),
        OrderKind::Stop {
            trigger_price: dec!(80000.0), // Stop below current price
        },
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key,
        state: request_open,
    };

    println!("Placing Stop order with non-UUID cid (should be rejected)...");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Inactive(rustrade_execution::order::state::InactiveOrderState::OpenFailed(
            rustrade_execution::error::OrderError::Rejected(err),
        )) => {
            println!("Stop order correctly rejected: {:?}", err);
            assert!(
                err.to_string().contains("UUID"),
                "Error message should mention UUID requirement"
            );
        }
        other => {
            panic!("Expected rejection for non-UUID cid, got: {:?}", other);
        }
    }
}

/// Test placing and canceling a Stop order with proper UUID cid.
#[tokio::test]
#[ignore]
async fn test_place_and_cancel_stop_order() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");

    // Use UUID cid as required for trigger orders
    let uuid_cid = ClientOrderId::uuid();
    println!("Using UUID cid: {}", uuid_cid);

    let order_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: strategy.clone(),
        cid: uuid_cid.clone(),
    };

    // Place a Stop order (sell stop below market to avoid triggering)
    // BTC ~$95k, so $50k stop is well below market
    let request_open = RequestOpen::new(
        Side::Sell,
        None, // Market trigger
        dec!(0.001),
        OrderKind::Stop {
            trigger_price: dec!(50000.0),
        },
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing Stop order: SELL 0.001 BTC-USDC-PERP @ stop $50,000");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Stop order placed successfully!");
            println!("  Client Order ID (UUID): {}", response.key.cid);
            println!("  Order ID: {}", open_state.id);

            // A resting trigger order comes back with an oid of the venue's own; one still
            // waiting to trigger comes back with nothing, addressable only by the cloid we sent.
            // Both cancel, by different endpoints -- which the variant states outright rather than
            // leaving the shape of a string to imply.
            println!(
                "  Addressable by: {}",
                match &open_state.id {
                    VenueOrderId::Assigned(_) => "venue oid",
                    VenueOrderId::ClientAssigned => "client id (cloid)",
                }
            );

            tokio::time::sleep(Duration::from_millis(500)).await;

            // Cancel using the order ID (works for both OID and cloid)
            let cancel_key = OrderKey {
                exchange: ExchangeId::HyperliquidPerp,
                instrument: &instrument,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling Stop order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(cancelled) => {
                    println!("Stop order canceled successfully!");
                    println!("  Cancelled at: {}", cancelled.time_exchange);
                }
                Err(e) => {
                    panic!("Cancel rejected: {:?}", e);
                }
            }
        }
        OrderState::Inactive(e) => {
            panic!("Stop order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// Test placing and canceling a TakeProfit order.
#[tokio::test]
#[ignore]
async fn test_place_and_cancel_take_profit_order() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");
    let uuid_cid = ClientOrderId::uuid();

    let order_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: strategy.clone(),
        cid: uuid_cid.clone(),
    };

    // Place a TakeProfit order (sell TP above market to avoid triggering)
    // BTC ~$95k, so $150k TP is well above market
    let request_open = RequestOpen::new(
        Side::Sell,
        None, // Market trigger
        dec!(0.001),
        OrderKind::TakeProfit {
            trigger_price: dec!(150000.0),
        },
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key,
        state: request_open,
    };

    println!("Placing TakeProfit order: SELL 0.001 BTC-USDC-PERP @ TP $150,000");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("TakeProfit order placed successfully!");
            println!("  Order ID (cloid): {}", open_state.id);

            tokio::time::sleep(Duration::from_millis(500)).await;

            // Cancel
            let cancel_key = OrderKey {
                exchange: ExchangeId::HyperliquidPerp,
                instrument: &response.key.instrument,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling TakeProfit order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(_) => println!("TakeProfit order canceled successfully!"),
                Err(e) => panic!("Cancel rejected: {:?}", e),
            }
        }
        OrderState::Inactive(e) => {
            panic!("TakeProfit order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// Test that TrailingStop orders are rejected (unsupported).
#[tokio::test]
#[ignore]
async fn test_trailing_stop_unsupported() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let order_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: StrategyId::new("test"),
        cid: ClientOrderId::uuid(),
    };

    let request_open = RequestOpen::new(
        Side::Sell,
        None,
        dec!(0.001),
        OrderKind::TrailingStop {
            offset: dec!(100.0),
            offset_type: rustrade_execution::order::TrailingOffsetType::Absolute,
            activation_price: None,
        },
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key,
        state: request_open,
    };

    println!("Placing TrailingStop order (should be rejected as unsupported)...");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Inactive(rustrade_execution::order::state::InactiveOrderState::OpenFailed(
            rustrade_execution::error::OrderError::UnsupportedOrderType(msg),
        )) => {
            println!("TrailingStop correctly rejected: {}", msg);
            assert!(msg.to_lowercase().contains("trailing"));
        }
        other => {
            panic!("Expected UnsupportedOrderType, got: {:?}", other);
        }
    }
}

// ============================================================================
// Account Stream Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_account_stream() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let assets: Vec<AssetNameExchange> = vec![];
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let stream_result = client.account_stream(&assets, &instruments).await;

    assert!(
        stream_result.is_ok(),
        "account_stream failed: {:?}",
        stream_result.err()
    );

    let mut stream = stream_result.unwrap();

    println!("Account stream started. Waiting for events (10 second timeout)...");
    println!(
        "(Place/cancel an order manually to see events, or run test_account_stream_with_order)"
    );

    let timeout = tokio::time::timeout(Duration::from_secs(10), async {
        let mut count = 0;
        while let Some(event) = stream.next().await {
            println!("Event: {:?}", event.kind);
            count += 1;
            if count >= 3 {
                break;
            }
        }
        count
    })
    .await;

    match timeout {
        Ok(count) => println!("Received {} events", count),
        Err(_) => println!("Timeout reached (this is normal if no orders are active)"),
    }
}

#[tokio::test]
#[ignore]
async fn test_account_stream_with_order() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    // Start account stream
    let assets: Vec<AssetNameExchange> = vec![];
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let stream_result = client.account_stream(&assets, &instruments).await;
    assert!(
        stream_result.is_ok(),
        "account_stream failed: {:?}",
        stream_result.err()
    );
    let mut stream = stream_result.unwrap();

    println!("Account stream started, placing order to trigger events...");

    // Give WebSocket time to fully connect
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Place an order to trigger stream events
    let instrument = eth_instrument();
    let strategy = StrategyId::new("stream-test");
    let order_cid = ClientOrderId::uuid();

    let order_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // ETH ~$3500 as of 2026, so $2000 is ~43% below - within 80% limit
    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(2000.0)),
        dec!(0.01),
        OrderKind::Limit,
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key,
        state: request_open,
    };

    let response = client.open_order(open_request).await;

    let order_id = match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Order placed: {}", open_state.id);
            Some(open_state.id.clone())
        }
        other => {
            println!("Order failed (may still get stream events): {:?}", other);
            None
        }
    };

    // Collect stream events
    println!("Collecting stream events...");
    let events = tokio::time::timeout(Duration::from_secs(5), async {
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            println!("  Stream event: {:?}", event.kind);
            events.push(event);
            if events.len() >= 5 {
                break;
            }
        }
        events
    })
    .await;

    match events {
        Ok(events) => println!("Received {} stream events", events.len()),
        Err(_) => println!("Stream timeout (events may have been received)"),
    }

    // Cleanup: cancel the order if it was placed
    if let Some(oid) = order_id {
        let cancel_key = OrderKey {
            exchange: ExchangeId::HyperliquidPerp,
            instrument: &instrument,
            strategy,
            cid: order_cid,
        };
        let cancel_request = rustrade_execution::order::OrderEvent {
            key: cancel_key,
            state: rustrade_execution::order::request::RequestCancel { id: Some(oid) },
        };
        let _ = client.cancel_order(cancel_request).await;
        println!("Cleanup: order cancelled");
    }
}

/// An order is reported under the client id it was placed with, by every path that reports it: the
/// account snapshot, the open-order listing, and the order updates on the account stream.
///
/// The venue stores the client id as a 16-byte `cloid` and echoes it back as `0x` and 32 hex
/// digits; anything that reported that string, or the venue `oid`, would fail here.
#[tokio::test]
#[ignore]
async fn test_order_is_reported_under_its_client_id() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );

    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let mut stream = client
        .account_stream(&[], &[])
        .await
        .expect("account_stream failed");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let instrument = eth_instrument();
    let order_cid = ClientOrderId::uuid();
    let key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy: StrategyId::new("cid-test"),
        cid: order_cid.clone(),
    };

    // Post-only, far below the market, so it rests; $16 notional clears the $10 minimum.
    let response = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1600.0)),
                dec!(0.01),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: true },
            ),
        })
        .await;
    let venue_id = match &response.state {
        OrderState::Active(ActiveOrderState::Open(open)) => open.id.clone(),
        other => panic!("Order did not rest: {other:?}"),
    };
    assert!(
        matches!(venue_id, VenueOrderId::Assigned(_)),
        "a resting order is named by its oid"
    );

    let snapshot = client
        .account_snapshot(&[], std::slice::from_ref(&instrument))
        .await
        .expect("account_snapshot failed");
    let entry = snapshot
        .instruments
        .iter()
        .find(|entry| entry.instrument == instrument)
        .expect("the requested instrument has an entry");
    assert!(entry.orders_complete, "the listing should be complete");
    let listed = entry
        .orders
        .iter()
        .find(|order| order.order.key.cid == order_cid)
        .unwrap_or_else(|| panic!("snapshot does not list {order_cid}: {:?}", entry.orders));
    match &listed.order.state {
        OrderState::Active(ActiveOrderState::Open(open)) => assert_eq!(open.id, venue_id),
        other => panic!("listed order is not Open: {other:?}"),
    }

    let open_orders = client
        .fetch_open_orders(std::slice::from_ref(&instrument))
        .await
        .expect("fetch_open_orders failed");
    assert!(
        open_orders.iter().any(|order| order.key.cid == order_cid),
        "fetch_open_orders does not list {order_cid}"
    );

    let cancel = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: rustrade_execution::order::request::RequestCancel { id: Some(venue_id) },
        })
        .await;
    assert!(cancel.state.is_ok(), "cancel failed: {:?}", cancel.state);

    // Both updates -- resting, then cancelled -- must name the order by its client id.
    let (mut saw_open, mut saw_cancelled) = (false, false);
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = stream.next().await {
            if let rustrade_execution::AccountEventKind::OrderSnapshot(snapshot) = event.kind {
                let order = snapshot.0;
                if order.order.key.cid != order_cid {
                    continue;
                }
                match order.order.state {
                    OrderState::Active(ActiveOrderState::Open(_)) => saw_open = true,
                    OrderState::Inactive(InactiveOrderState::Cancelled(_)) => saw_cancelled = true,
                    _ => {}
                }
                if saw_open && saw_cancelled {
                    break;
                }
            }
        }
    })
    .await;
    assert!(saw_open, "no Open update under {order_cid}");
    assert!(saw_cancelled, "no Cancelled update under {order_cid}");

    let snapshot = client
        .account_snapshot(&[], std::slice::from_ref(&instrument))
        .await
        .expect("account_snapshot failed");
    let entry = snapshot
        .instruments
        .iter()
        .find(|entry| entry.instrument == instrument)
        .expect("a requested instrument is listed even with nothing open");
    assert!(entry.orders_complete);
    assert!(
        entry
            .orders
            .iter()
            .all(|order| order.order.key.cid != order_cid),
        "the cancelled order is still listed"
    );
}

// ============================================================================
// Edge Case Tests
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_cancel_nonexistent_order() {
    init_logging();

    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");
    let order_cid = ClientOrderId::new("nonexistent-order");

    let cancel_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy,
        cid: order_cid,
    };

    let cancel_request = rustrade_execution::order::OrderEvent {
        key: cancel_key,
        state: rustrade_execution::order::request::RequestCancel {
            id: Some(VenueOrderId::Assigned(
                rustrade_execution::order::id::OrderId::new("999999999"),
            )),
        },
    };

    let response = client.cancel_order(cancel_request).await;

    // Hyperliquid answers with a top-level `ok` and the error in the order's own status, which
    // must not read as a cancel.
    println!("Cancel nonexistent order result: {:?}", response.state);
    assert!(
        matches!(
            response.state,
            Err(rustrade_execution::error::OrderError::Rejected(
                rustrade_execution::error::ApiError::OrderRejected(_)
            ))
        ),
        "a cancel of an order Hyperliquid does not hold must be rejected, got {:?}",
        response.state
    );
}

#[tokio::test]
#[ignore]
async fn test_cancel_without_order_id() {
    init_logging();

    let config = test_config();
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let instrument = btc_instrument();
    let strategy = StrategyId::new("test-strategy");
    let order_cid = ClientOrderId::new("no-id-order");

    let cancel_key = OrderKey {
        exchange: ExchangeId::HyperliquidPerp,
        instrument: &instrument,
        strategy,
        cid: order_cid,
    };

    let cancel_request = rustrade_execution::order::OrderEvent {
        key: cancel_key,
        state: rustrade_execution::order::request::RequestCancel { id: None },
    };

    let response = client.cancel_order(cancel_request).await;

    assert!(
        response.state.is_err(),
        "Expected rejection when order ID is missing"
    );
    println!("Cancel correctly rejected: {:?}", response.state.err());
}

/// The precision check accepts what Hyperliquid accepts at its boundaries: a BTC sell at an
/// integer price past 5 significant figures, and a size at the asset's full `szDecimals`, both of
/// which the client once rounded. Each order rests away from the market, then is cancelled.
#[tokio::test]
#[ignore] // Requires a Hyperliquid testnet account
async fn test_boundary_precision_orders_rest() {
    use rust_decimal::{Decimal, RoundingStrategy};

    init_logging();
    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");

    let info =
        hyperliquid_rust_sdk::InfoClient::new(None, Some(hyperliquid_rust_sdk::BaseUrl::Testnet))
            .await
            .expect("Failed to create InfoClient");
    let mids = info.all_mids().await.expect("Failed to read allMids");
    let mid = |coin: &str| -> Decimal {
        mids.get(coin)
            .unwrap_or_else(|| panic!("allMids has no {coin} mid"))
            .parse()
            .expect("mid is a decimal")
    };

    // A sell 20% above the market, at an integer of at least 6 digits ending in 1, so it keeps 6
    // significant figures.
    let btc_price = (mid("BTC") * dec!(1.2))
        .max(dec!(100000))
        .trunc()
        .checked_div(dec!(10))
        .expect("divides")
        .trunc()
        * dec!(10)
        + dec!(1);
    // A buy 30% below the market, rounded down to the rules.
    let eth = eth_instrument();
    let eth_precision = client.order_precision(&eth).expect("ETH is listed");
    let eth_price = eth_precision.round_price(mid("ETH") * dec!(0.7), RoundingStrategy::ToZero);

    let btc = btc_instrument();
    let btc_precision = client.order_precision(&btc).expect("BTC is listed");
    for (instrument, precision, side, price) in [
        (&btc, btc_precision, Side::Sell, btc_price),
        (&eth, eth_precision, Side::Buy, eth_price),
    ] {
        // About $12, above the $10 minimum, at the asset's full size decimals.
        let quantity = precision.round_quantity(dec!(12) / price, RoundingStrategy::AwayFromZero);
        precision
            .check_price(price)
            .expect("the price meets the rules");
        precision
            .check_quantity(quantity)
            .expect("the quantity meets the rules");
        println!("Placing {side:?} {quantity} {instrument} @ {price}");

        let key = OrderKey {
            exchange: ExchangeId::HyperliquidPerp,
            instrument,
            strategy: StrategyId::new("test-precision"),
            cid: ClientOrderId::uuid(),
        };
        let response = client
            .open_order(rustrade_execution::order::OrderEvent {
                key: key.clone(),
                state: RequestOpen::new(
                    side,
                    Some(price),
                    quantity,
                    OrderKind::Limit,
                    TimeInForce::GoodUntilCancelled { post_only: false },
                ),
            })
            .await;
        let OrderState::Active(ActiveOrderState::Open(open)) = &response.state else {
            panic!(
                "{instrument} @ {price} x {quantity} was not resting: {:?}",
                response.state
            );
        };

        tokio::time::sleep(Duration::from_millis(500)).await;
        let cancelled = client
            .cancel_order(rustrade_execution::order::OrderEvent {
                key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open.id.clone()),
                },
            })
            .await;
        assert!(
            cancelled.state.is_ok(),
            "cancel of {instrument}: {:?}",
            cancelled.state
        );
    }
}

/// The venue's open orders of `wallet`, from `frontendOpenOrders`, as raw JSON. Unlike the open
/// orders the client reads, each carries its time in force and whether it waits on a trigger.
async fn frontend_open_orders(
    info: &hyperliquid_rust_sdk::InfoClient,
    wallet: &str,
) -> Vec<serde_json::Value> {
    let body = serde_json::json!({ "type": "frontendOpenOrders", "user": wallet });
    let text = info
        .http_client
        .post("/info", body.to_string())
        .await
        .expect("frontendOpenOrders answers");
    serde_json::from_str(&text).expect("frontendOpenOrders is a JSON array")
}

/// A stop-limit or take-profit-limit order carries no time in force, and once triggered places a
/// limit order that rests until cancelled, as `Gtc`. This is why the clients take only
/// `GoodUntilCancelled` on those kinds.
///
/// Each order is a buy whose trigger the market has already crossed, so it triggers at once, with
/// its limit 15% below the market, so the triggered order rests unfilled. Each is cancelled.
#[tokio::test]
#[ignore]
async fn test_a_triggered_limit_order_rests_until_cancelled() {
    use rust_decimal::{Decimal, RoundingStrategy};

    init_logging();
    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");
    let wallet = client.wallet_address();
    let info =
        hyperliquid_rust_sdk::InfoClient::new(None, Some(hyperliquid_rust_sdk::BaseUrl::Testnet))
            .await
            .expect("Failed to create InfoClient");
    let mids = info.all_mids().await.expect("Failed to read allMids");
    let mid: Decimal = mids
        .get("ETH")
        .expect("allMids has an ETH mid")
        .parse()
        .expect("mid is a decimal");

    let eth = eth_instrument();
    let precision = client.order_precision(&eth).expect("ETH is listed");
    let round = |price| precision.round_price(price, RoundingStrategy::ToZero);
    let limit = round(mid * dec!(0.85));
    // About $12, above the $10 minimum.
    let quantity = precision.round_quantity(dec!(12) / limit, RoundingStrategy::AwayFromZero);

    // A buy stop triggers once the price is above its trigger, a buy take profit once it is below.
    for kind in [
        OrderKind::StopLimit {
            trigger_price: round(mid * dec!(0.9)),
        },
        OrderKind::TakeProfitLimit {
            trigger_price: round(mid * dec!(1.1)),
        },
    ] {
        let cid = ClientOrderId::uuid();
        let cloid = format!("0x{}", cid.0.replace('-', ""));
        let key = OrderKey {
            exchange: ExchangeId::HyperliquidPerp,
            instrument: &eth,
            strategy: StrategyId::new("test-triggered-limit"),
            cid,
        };
        println!("Placing {kind} BUY {quantity} {eth} @ {limit}");
        let response = client
            .open_order(rustrade_execution::order::OrderEvent {
                key: key.clone(),
                state: RequestOpen::new(
                    Side::Buy,
                    Some(limit),
                    quantity,
                    kind,
                    TimeInForce::GoodUntilCancelled { post_only: false },
                ),
            })
            .await;
        assert!(
            matches!(response.state, OrderState::Active(_)),
            "{kind} was not placed: {:?}",
            response.state
        );

        // The venue reports the triggered order still open, under the same cloid.
        let mut triggered = None;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            triggered = frontend_open_orders(&info, &wallet)
                .await
                .into_iter()
                .find(|open| open["cloid"] == cloid.as_str() && open["isTrigger"] == false);
            if triggered.is_some() {
                break;
            }
        }

        let cancelled = client
            .cancel_order(rustrade_execution::order::OrderEvent {
                key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(VenueOrderId::ClientAssigned),
                },
            })
            .await;

        let triggered = triggered.unwrap_or_else(|| panic!("{kind} did not trigger and rest"));
        println!(
            "  triggered: tif={} triggerCondition={} orderType={}",
            triggered["tif"], triggered["triggerCondition"], triggered["orderType"]
        );
        assert_eq!(triggered["tif"], "Gtc", "{kind}");
        assert_eq!(triggered["triggerCondition"], "Triggered", "{kind}");
        assert!(
            cancelled.state.is_ok(),
            "cancel of {kind}: {:?}",
            cancelled.state
        );
    }
}

/// An open-order listing and an order lookup report each order's kind, trigger and time in force
/// as Hyperliquid records them: a post-only limit as post-only; a trigger order not yet triggered
/// with its trigger and no time in force, a stop or take-profit market order with no limit price.
/// A triggered stop-limit order is listed as the `Gtc` limit order it placed, the listing having
/// dropped its trigger, and looked up as placed.
///
/// Every order is an ETH buy of about $12 that cannot fill: limits 15% below the market,
/// untriggered stops and take profits whose triggers the market has not reached, and a stop limit
/// whose trigger it has, with its limit 15% below. Each is cancelled.
#[tokio::test]
#[ignore]
async fn test_open_orders_are_read_back_with_their_kind_and_time_in_force() {
    use rust_decimal::{Decimal, RoundingStrategy};
    use rustrade_execution::client::VenueOrderStatus;

    init_logging();
    let config = test_config();
    assert_eq!(
        config.network,
        Network::Testnet,
        "This test MUST run on testnet only!"
    );
    let client = HyperliquidClient::connect(config)
        .await
        .expect("Failed to connect");
    let info =
        hyperliquid_rust_sdk::InfoClient::new(None, Some(hyperliquid_rust_sdk::BaseUrl::Testnet))
            .await
            .expect("Failed to create InfoClient");
    let mid: Decimal = info
        .all_mids()
        .await
        .expect("Failed to read allMids")
        .get("ETH")
        .expect("allMids has an ETH mid")
        .parse()
        .expect("mid is a decimal");

    let eth = eth_instrument();
    let precision = client.order_precision(&eth).expect("ETH is listed");
    let round = |factor| precision.round_price(mid * factor, RoundingStrategy::ToZero);
    let limit = round(dec!(0.85));
    let quantity = precision.round_quantity(dec!(12) / limit, RoundingStrategy::AwayFromZero);
    let gtc = TimeInForce::GoodUntilCancelled { post_only: false };
    let post_only = TimeInForce::GoodUntilCancelled { post_only: true };
    let unreported = TimeInForce::Unreported;
    let above = round(dec!(1.1));
    let below = round(dec!(0.9));
    let stop_limit = round(dec!(1.12));
    let take_profit_limit = round(dec!(0.89));

    struct Case {
        kind: OrderKind,
        price: Option<Decimal>,
        time_in_force: TimeInForce,
        /// Kind, price and time in force as listed.
        listed: (OrderKind, Option<Decimal>, TimeInForce),
        /// As looked up: `orderStatus` keeps the placement record.
        looked_up: (OrderKind, Option<Decimal>, TimeInForce),
    }
    let case = |kind, price, time_in_force, listed, looked_up| Case {
        kind,
        price,
        time_in_force,
        listed,
        looked_up,
    };
    let stop = OrderKind::Stop {
        trigger_price: above,
    };
    let stop_limit_kind = OrderKind::StopLimit {
        trigger_price: above,
    };
    let take_profit = OrderKind::TakeProfit {
        trigger_price: below,
    };
    let take_profit_limit_kind = OrderKind::TakeProfitLimit {
        trigger_price: below,
    };
    // A buy stop triggers at once when its trigger is below the market.
    let triggered = OrderKind::StopLimit {
        trigger_price: below,
    };
    let cases = [
        case(
            OrderKind::Limit,
            Some(limit),
            post_only,
            (OrderKind::Limit, Some(limit), post_only),
            (OrderKind::Limit, Some(limit), post_only),
        ),
        case(
            stop,
            None,
            gtc,
            (stop, None, unreported),
            (stop, None, unreported),
        ),
        case(
            stop_limit_kind,
            Some(stop_limit),
            gtc,
            (stop_limit_kind, Some(stop_limit), unreported),
            (stop_limit_kind, Some(stop_limit), unreported),
        ),
        case(
            take_profit,
            None,
            gtc,
            (take_profit, None, unreported),
            (take_profit, None, unreported),
        ),
        case(
            take_profit_limit_kind,
            Some(take_profit_limit),
            gtc,
            (take_profit_limit_kind, Some(take_profit_limit), unreported),
            (take_profit_limit_kind, Some(take_profit_limit), unreported),
        ),
        case(
            triggered,
            Some(limit),
            gtc,
            (OrderKind::Limit, Some(limit), gtc),
            (triggered, Some(limit), unreported),
        ),
    ];

    let mut placed = Vec::new();
    for case in &cases {
        let key = OrderKey {
            exchange: ExchangeId::HyperliquidPerp,
            instrument: &eth,
            strategy: StrategyId::new("test-read-back-terms"),
            cid: ClientOrderId::uuid(),
        };
        let response = client
            .open_order(rustrade_execution::order::OrderEvent {
                key: key.clone(),
                state: RequestOpen::new(
                    Side::Buy,
                    case.price,
                    quantity,
                    case.kind,
                    case.time_in_force,
                ),
            })
            .await;
        println!(
            "Placed {} BUY {quantity} {eth} @ {:?}: {:?}",
            case.kind, case.price, response.state
        );
        placed.push((key, matches!(response.state, OrderState::Active(_))));
    }

    // Read back before asserting, so every order is cancelled whatever the outcome.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let listed = client.fetch_open_orders(std::slice::from_ref(&eth)).await;
    let mut looked_up = Vec::new();
    for (key, _) in &placed {
        let key = OrderKey {
            exchange: key.exchange,
            instrument: eth.clone(),
            strategy: key.strategy.clone(),
            cid: key.cid.clone(),
        };
        looked_up.push(client.fetch_order_status(&key).await);
    }

    for (key, _) in &placed {
        let cancelled = client
            .cancel_order(rustrade_execution::order::OrderEvent {
                key: key.clone(),
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(VenueOrderId::ClientAssigned),
                },
            })
            .await;
        assert!(cancelled.state.is_ok(), "cancel: {:?}", cancelled.state);
    }

    let listed = listed.expect("fetch_open_orders");
    for (((key, accepted), case), looked_up) in placed.iter().zip(&cases).zip(looked_up) {
        let placed_kind = case.kind;
        assert!(accepted, "{placed_kind} was not placed");
        let order = listed
            .iter()
            .find(|order| order.key.cid == key.cid)
            .unwrap_or_else(|| panic!("{placed_kind} is not listed"));
        println!(
            "Listed {placed_kind}: kind {} price {:?} tif {:?}",
            order.kind, order.price, order.time_in_force
        );
        assert_eq!(
            (order.kind, order.price, order.time_in_force),
            case.listed,
            "listed {placed_kind}"
        );

        let VenueOrderStatus::Live(found) = looked_up.expect("fetch_order_status") else {
            panic!("{placed_kind} is not live when looked up");
        };
        println!(
            "Looked up {placed_kind}: kind {} price {:?} tif {:?}",
            found.kind, found.price, found.time_in_force
        );
        assert_eq!(
            (found.kind, found.price, found.time_in_force),
            case.looked_up,
            "looked up {placed_kind}"
        );
    }
}

// ============================================================================
// Amends
// ============================================================================

/// What [`amend_tests`] needs: a client on testnet, its account stream, the ETH mid and precision.
mod amend_tests {
    use super::*;
    use futures::stream::BoxStream;
    use rust_decimal::{Decimal, RoundingStrategy};
    use rustrade_execution::{
        UnindexedAccountEvent,
        client::{VenueOrderStatus, hyperliquid::OrderPrecision},
        error::{AmendRefusal, ApiError, OrderError},
        order::{
            OrderEvent,
            amend::{AmendPatch, AmendTarget, RequestAmend},
            request::{ReduceOnly, RequestCancel},
            state::{Cancelled, EndReason, Open},
        },
    };

    pub(super) struct Setup {
        pub client: HyperliquidClient,
        pub stream: BoxStream<'static, UnindexedAccountEvent>,
        pub mid: Decimal,
        pub precision: OrderPrecision,
        pub instrument: InstrumentNameExchange,
    }

    pub(super) async fn setup() -> Setup {
        init_logging();
        let config = test_config();
        assert_eq!(
            config.network,
            Network::Testnet,
            "This test MUST run on testnet only!"
        );
        let client = HyperliquidClient::connect(config)
            .await
            .expect("Failed to connect");
        let stream = client
            .account_stream(&[], &[])
            .await
            .expect("account_stream");
        tokio::time::sleep(Duration::from_millis(500)).await;
        let info = hyperliquid_rust_sdk::InfoClient::new(
            None,
            Some(hyperliquid_rust_sdk::BaseUrl::Testnet),
        )
        .await
        .expect("Failed to create InfoClient");
        let mid: Decimal = info
            .all_mids()
            .await
            .expect("Failed to read allMids")
            .get("ETH")
            .expect("allMids has an ETH mid")
            .parse()
            .expect("mid is a decimal");
        let instrument = eth_instrument();
        let precision = client.order_precision(&instrument).expect("ETH is listed");
        Setup {
            client,
            stream,
            mid,
            precision,
            instrument,
        }
    }

    impl Setup {
        pub fn price(&self, factor: Decimal) -> Decimal {
            self.precision
                .round_price(self.mid * factor, RoundingStrategy::ToZero)
        }

        /// A quantity worth about 12 USDC at `price`, above the 10 USDC minimum.
        pub fn quantity(&self, price: Decimal) -> Decimal {
            self.precision
                .round_quantity(dec!(12) / price, RoundingStrategy::AwayFromZero)
        }

        pub fn key(&self, cid: &ClientOrderId) -> OrderKey<ExchangeId, &InstrumentNameExchange> {
            OrderKey {
                exchange: ExchangeId::HyperliquidPerp,
                instrument: &self.instrument,
                strategy: StrategyId::new("amend-test"),
                cid: cid.clone(),
            }
        }

        /// Places a buy, returning its `Open` and the target an amend of it starts from.
        pub async fn place(
            &self,
            cid: &ClientOrderId,
            kind: OrderKind,
            price: Decimal,
            quantity: Decimal,
            time_in_force: TimeInForce,
        ) -> (Open, AmendTarget) {
            let response = self
                .client
                .open_order(OrderEvent {
                    key: self.key(cid),
                    state: RequestOpen::new(Side::Buy, Some(price), quantity, kind, time_in_force),
                })
                .await;
            let OrderState::Active(ActiveOrderState::Open(open)) = response.state else {
                panic!("{kind} not placed: {:?}", response.state);
            };
            let target = AmendTarget {
                side: Side::Buy,
                price: Some(price),
                quantity,
                kind,
                time_in_force,
                reduce_only: Some(ReduceOnly::No),
            };
            (open, target)
        }

        pub async fn amend(
            &self,
            cid: &ClientOrderId,
            open: &Open,
            current: AmendTarget,
            patch: AmendPatch,
        ) -> rustrade_execution::order::request::UnindexedOrderResponseAmend {
            self.client
                .amend_order(OrderEvent {
                    key: self.key(cid),
                    state: RequestAmend::new(open.id.clone(), patch, current, Decimal::ZERO),
                })
                .await
        }

        pub async fn cancel(&self, cid: &ClientOrderId, id: VenueOrderId) {
            let response = self
                .client
                .cancel_order(OrderEvent {
                    key: self.key(cid),
                    state: RequestCancel { id: Some(id) },
                })
                .await;
            println!("cancel {cid}: {:?}", response.state);
        }

        /// The next order report under `cid` on the account stream that `wanted` accepts, within
        /// ten seconds.
        pub async fn reported(
            &mut self,
            cid: &ClientOrderId,
            wanted: impl Fn(&rustrade_execution::order::report::UnindexedOrderReport) -> bool,
        ) -> rustrade_execution::order::report::UnindexedOrderReport {
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(event) = self.stream.next().await {
                    if let rustrade_execution::AccountEventKind::OrderSnapshot(snapshot) =
                        event.kind
                        && snapshot.0.order.key.cid == *cid
                        && wanted(&snapshot.0)
                    {
                        return snapshot.0;
                    }
                }
                panic!("account stream ended");
            })
            .await
            .expect("the order was reported within ten seconds")
        }

        /// No order of this account is open.
        pub async fn assert_flat(&self) {
            let open = self
                .client
                .fetch_open_orders(&[])
                .await
                .expect("fetch_open_orders");
            assert!(open.is_empty(), "orders left open: {open:?}");
        }
    }

    /// A post-only limit order and an untriggered trigger order are amended in price, quantity
    /// and trigger under a new oid, linked to the old on the account stream; a `Gtc` limit order
    /// is refused unsent and left as it was.
    #[tokio::test]
    #[ignore]
    async fn test_amend_replaces_the_order_under_a_new_oid() {
        let mut setup = setup().await;
        let post_only = TimeInForce::GoodUntilCancelled { post_only: true };
        let gtc = TimeInForce::GoodUntilCancelled { post_only: false };

        // A post-only buy 15% below the mid, amended down to 16% below and doubled.
        let cid = ClientOrderId::uuid();
        let (price, new_price) = (setup.price(dec!(0.85)), setup.price(dec!(0.84)));
        let quantity = setup.quantity(price);
        let (open, current) = setup
            .place(&cid, OrderKind::Limit, price, quantity, post_only)
            .await;
        let patch = AmendPatch::default()
            .with_price(new_price)
            .with_quantity(quantity * dec!(2));
        let response = setup.amend(&cid, &open, current, patch).await;
        let amended = response.state.expect("the amend is made");
        println!("amended post-only: {amended:?}");
        assert_eq!(amended.previous_id, Some(open.id.clone()));
        assert!(amended.open.id.contradicts(&open.id), "a new oid");
        assert_eq!(
            (amended.price, amended.quantity),
            (Some(new_price), quantity * dec!(2))
        );
        let old = open.id.assigned().cloned().unwrap();
        let report = setup
            .reported(&cid, |report| report.replaces.is_some())
            .await;
        assert_eq!(
            report.replaces.as_ref().map(|link| link.id.clone()),
            Some(old)
        );
        assert_eq!(report.order.quantity, quantity * dec!(2));
        let listed = setup
            .client
            .fetch_open_orders(std::slice::from_ref(&setup.instrument))
            .await
            .expect("fetch_open_orders");
        let listed = listed
            .iter()
            .find(|order| order.key.cid == cid)
            .expect("the amended order is listed");
        assert_eq!(listed.state.id, amended.open.id);
        assert_eq!(listed.time_in_force, post_only);
        assert_eq!(listed.price, Some(new_price));
        setup.cancel(&cid, amended.open.id).await;

        // A Gtc buy: a modify would make it post-only, so it is refused unsent.
        let cid = ClientOrderId::uuid();
        let (open, current) = setup
            .place(&cid, OrderKind::Limit, price, quantity, gtc)
            .await;
        let response = setup
            .amend(
                &cid,
                &open,
                current,
                AmendPatch::default().with_price(new_price),
            )
            .await;
        assert!(
            matches!(
                response.state,
                Err(OrderError::AmendRefused(AmendRefusal::Venue(_)))
            ),
            "{:?}",
            response.state
        );
        setup.cancel(&cid, open.id).await;

        // A take-profit-limit buy, which triggers once the market falls to 11% below the mid.
        let cid = ClientOrderId::uuid();
        let (trigger, limit) = (setup.price(dec!(0.89)), setup.price(dec!(0.88)));
        let (new_trigger, new_limit) = (setup.price(dec!(0.87)), setup.price(dec!(0.86)));
        let (open, current) = setup
            .place(
                &cid,
                OrderKind::TakeProfitLimit {
                    trigger_price: trigger,
                },
                limit,
                setup.quantity(limit),
                gtc,
            )
            .await;
        let patch = AmendPatch::default()
            .with_trigger_price(new_trigger)
            .with_price(new_limit);
        let response = setup.amend(&cid, &open, current, patch).await;
        let amended = response.state.expect("the trigger amend is made");
        println!("amended take-profit-limit: {amended:?}");
        assert!(amended.open.id.contradicts(&open.id), "a new oid");
        assert_eq!(
            amended.kind,
            OrderKind::TakeProfitLimit {
                trigger_price: new_trigger
            }
        );
        let listed = setup
            .client
            .fetch_open_orders(std::slice::from_ref(&setup.instrument))
            .await
            .expect("fetch_open_orders");
        let found = listed
            .iter()
            .find(|order| order.key.cid == cid)
            .expect("the amended trigger order is listed");
        assert_eq!(found.state.id, amended.open.id);
        assert_eq!(found.kind, amended.kind);
        assert_eq!(found.price, Some(new_limit));
        setup.cancel(&cid, amended.open.id).await;

        tokio::time::sleep(Duration::from_secs(1)).await;
        setup.assert_flat().await;
    }

    /// A lookup by client order id finds an amended order live under its new oid while it rests,
    /// and its own end once it is cancelled, for a limit and a trigger order. Hyperliquid's own
    /// record by cloid is the replaced order's, cancelled, for as long as the replacement rests.
    #[tokio::test]
    #[ignore]
    async fn test_a_lookup_finds_an_amended_order() {
        let setup = setup().await;
        let limit = setup.price(dec!(0.85));
        let post_only = TimeInForce::GoodUntilCancelled { post_only: true };
        let gtc = TimeInForce::GoodUntilCancelled { post_only: false };
        let take_profit = OrderKind::TakeProfitLimit {
            trigger_price: setup.price(dec!(0.89)),
        };
        // Judged once every order is cancelled, so a failure leaves none open: an amend not made
        // cancels whichever order rests under the cloid, as its outcome may be unknown.
        let mut found = Vec::new();
        for (kind, time_in_force) in [(OrderKind::Limit, post_only), (take_profit, gtc)] {
            let cid = ClientOrderId::uuid();
            let (open, current) = setup
                .place(&cid, kind, limit, setup.quantity(limit), time_in_force)
                .await;
            let new_price = setup.price(dec!(0.84));
            let patch = AmendPatch::default().with_price(new_price);
            let response = setup.amend(&cid, &open, current, patch).await;
            let amended = match response.state {
                Ok(amended) => amended,
                Err(error) => {
                    setup.cancel(&cid, VenueOrderId::ClientAssigned).await;
                    panic!("the {kind} amend is not made: {error:?}");
                }
            };
            let key = OrderKey {
                exchange: ExchangeId::HyperliquidPerp,
                instrument: setup.instrument.clone(),
                strategy: StrategyId::new("amend-test"),
                cid: cid.clone(),
            };
            let mut resting = Vec::new();
            for wait_ms in [0, 500, 2000] {
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                resting.push(setup.client.fetch_order_status(&key).await);
            }
            setup.cancel(&cid, amended.open.id.clone()).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            let ended = setup.client.fetch_order_status(&key).await;
            println!("{kind} {} -> {}", open.id, amended.open.id);
            println!("  resting: {resting:?}\n  ended: {ended:?}");
            found.push((new_price, amended.open.id, resting, ended));
        }
        setup.assert_flat().await;

        for (price, id, resting, ended) in found {
            for status in resting {
                let Ok(VenueOrderStatus::Live(order)) = status else {
                    panic!("expected the replacement live as {id}, got {status:?}");
                };
                assert_eq!((order.state.id, order.price), (id.clone(), Some(price)));
            }
            let Ok(VenueOrderStatus::Ended(order)) = ended else {
                panic!("expected the replacement ended as {id}, got {ended:?}");
            };
            let InactiveOrderState::Cancelled(cancelled) = order.state else {
                panic!("expected cancelled, got {:?}", order.state);
            };
            assert_eq!(Some(&cancelled.id), id.assigned());
        }
    }

    /// A post-only amend the market would cross: Hyperliquid cancels the order and refuses its
    /// replacement, so the order has ended, and the account stream reports it cancelled for the
    /// refused amend.
    #[tokio::test]
    #[ignore]
    async fn test_a_refused_amend_ends_the_order() {
        let mut setup = setup().await;
        let cid = ClientOrderId::uuid();
        let price = setup.price(dec!(0.85));
        let quantity = setup.quantity(price);
        let (open, current) = setup
            .place(
                &cid,
                OrderKind::Limit,
                price,
                quantity,
                TimeInForce::GoodUntilCancelled { post_only: true },
            )
            .await;

        let crossing = setup.price(dec!(1.05));
        let response = setup
            .amend(
                &cid,
                &open,
                current,
                AmendPatch::default().with_price(crossing),
            )
            .await;
        assert_eq!(
            response.state,
            Err(OrderError::AmendEndedOrder(
                AmendRefusal::WouldTakeLiquidity
            ))
        );
        let report = setup
            .reported(&cid, |report| {
                matches!(
                    report.order.state,
                    OrderState::Inactive(InactiveOrderState::Cancelled(_))
                )
            })
            .await;
        let OrderState::Inactive(InactiveOrderState::Cancelled(Cancelled { id, reason, .. })) =
            report.order.state
        else {
            unreachable!();
        };
        assert_eq!(Some(&id), open.id.assigned());
        assert_eq!(reason, Some(EndReason::AmendRefused));

        let response = setup
            .client
            .cancel_order(OrderEvent {
                key: setup.key(&cid),
                state: RequestCancel {
                    id: Some(open.id.clone()),
                },
            })
            .await;
        assert!(
            matches!(
                response.state,
                Err(OrderError::Rejected(ApiError::OrderNotLive(_)))
            ),
            "{:?}",
            response.state
        );
        setup.assert_flat().await;
    }
}
