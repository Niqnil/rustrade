//! IBKR Execution Client Integration Tests
//!
//! These tests require IB Gateway or TWS running on localhost:4002 (paper account).
//!
//! # Status
//!
//! **Run on CI by the `IBKR Paper` workflow** (`.github/workflows/ibkr-paper.yml`): weekly in the
//! US regular session and on demand, against an IB Gateway container logged in to the paper
//! account. Its default set skips the short-sale, pre-market and `_raw` tests; see the workflow for
//! why. Its log shows test names, results and panic sites only, so run a failing test locally to
//! see its output.
//!
//! **Tested locally:** All execution tests (Tier 0) run on paper trading accounts
//! — no market data subscriptions needed. The shortability tests (Tier 1) need market data.
//!
//! # Safety
//!
//! **All tests use paper trading accounts only.** The `IBKR_PAPER_ACCOUNT` env var is required
//! and tests connect to port 4002 (Gateway paper) or 7497 (TWS paper). Never configure these
//! tests to use a live trading account.
//!
//! # Prerequisites
//!
//! 1. IB Gateway or TWS running with API enabled
//! 2. Paper trading account (set IBKR_PAPER_ACCOUNT env var)
//! 3. Port 4002 (Gateway paper) or 7497 (TWS paper)
//!
//! # Running
//!
//! ```bash
//! # Run all IBKR integration tests
//! IBKR_PAPER_ACCOUNT=<account_id> cargo test --test ibkr_execution --features ibkr -- --ignored
//!
//! # Run specific test
//! IBKR_PAPER_ACCOUNT=<account_id> cargo test --test ibkr_execution --features ibkr test_connection -- --ignored
//! ```
//!
//! # Subscription Tiers
//!
//! Tests are organized by the market data subscriptions required to run them.
//!
//! ## Tier 0: Paper Account Only (FREE)
//!
//! No market data subscriptions needed — just a paper trading account.
//!
//! | Test | Description |
//! |------|-------------|
//! | `test_connection` | Connect to IB Gateway |
//! | `test_contract_registration` | Resolve contracts, and refuse unresolved or duplicate ones |
//! | `test_connect_refuses_a_configured_contract_it_cannot_register` | Strict connect fails, listing every bad contract, and frees the client ID |
//! | `test_lenient_connect_reports_the_contracts_it_skips` | Lenient connect registers the rest and returns the skips |
//! | `test_fetch_balances` | Fetch account balances |
//! | `test_balances_read_repeatedly_on_one_connection` | More balance reads and snapshots than IB allows summary requests, one after another and at once; and the figures match IB's account summary |
//! | `test_account_snapshot` | Fetch full account snapshot |
//! | `test_account_snapshot_positions_match_ib` | The snapshot's positions match IB's own position listing |
//! | `test_fetch_open_orders` | Fetch currently open orders |
//! | `test_filtered_reads_refuse_an_instrument_they_cannot_match` | A read filtered to an unregistered or miscased name fails with `InstrumentInvalid` |
//! | `test_account_stream` | Stream account events |
//! | `test_fetch_trades` | Fetch historical trades |
//! | `test_account_reads_while_the_connection_is_down` | A dropped connection fails the account reads as transient `Connectivity` |
//! | `test_order_id_mapping_cleanup` | Test stale order cleanup |
//! | `test_place_and_cancel_limit_order` | Place and cancel limit order |
//! | `test_order_without_registered_contract` | Verify rejection for unknown contract |
//! | `test_cancel_nonexistent_order` | Verify rejection for unknown order |
//! | `test_cancel_produces_cancelled_not_expired` | Verify Cancelled vs Expired state |
//! | `test_place_and_cancel_stop_order` | Stop order lifecycle |
//! | `test_place_and_cancel_stop_limit_order` | Stop-limit order lifecycle |
//! | `test_place_and_cancel_trailing_stop_percentage` | Trailing stop (%) lifecycle |
//! | `test_place_and_cancel_trailing_stop_limit_absolute` | Trailing stop-limit ($) lifecycle |
//! | `test_place_and_cancel_trailing_stop_limit_percentage` | Trailing stop-limit (%) lifecycle |
//! | `test_place_and_cancel_bracket_order` | Bracket order with OCA |
//! | `test_bracket_order_oca_group_linkage` | Verify OCA group linkage |
//! | `test_place_and_cancel_gtd_order` | Good-Till-Date order |
//! | `test_gtd_expiry_reads_back_after_a_restart` | A GTD expiry parsed from IB's open and completed orders by clients that never saw the order |
//! | `test_a_modify_made_away_is_reported_after_a_restart` | A modify made while disconnected is listed, and stated on the stream, after a restart |
//! | `test_amend_a_resting_limit_order` | Amend a limit's price, quantity and both in place; a refused amend leaves it; two back to back are never answered made when IB did not make them; an amend of a cancelled order is refused |
//! | `test_amend_a_resting_stop_limit_order` | Amend a stop-limit's trigger and limit together |
//! | `test_amend_an_adaptive_order` | Place an Adaptive limit and amend its price: IB lists the algo after both, and the amend is made |
//! | `test_place_moo_order_premarket` | Market-on-Open (timing-sensitive) |
//! | `test_place_loo_order_premarket` | Limit-on-Open (timing-sensitive) |
//! | `test_orders_found_by_client_order_id_across_a_restart` | Snapshot orders, adoption after a restart, ended-order lookup |
//! | `test_account_values_raw` | Print every account summary tag and account update value, and the positions. Asserts nothing |
//! | `test_event_time_formats_raw` | Print the session's time zone and the raw time text of the last 7 days' executions and of completed orders. Read only; asserts nothing |
//! | `test_open_paper_short` | Sell `IBKR_SHORT_QTY` (default 100) of `IBKR_SHORT_SYMBOL` (default AAPL) at market. Regular trading hours only |
//! | `test_close_paper_short` | Buy the same back at market. Regular trading hours only |
//!
//! ## Tier 1: Market Data
//!
//! IB sends its shortable ticks only to an account entitled to the stock's market data; a paper
//! account may need the live account's market data shared with it. Both tests read the stocks in
//! `IBKR_SHORTABILITY_SYMBOLS` (comma-separated, default `AAPL`).
//!
//! | Test | Description |
//! |------|-------------|
//! | `test_fetch_shortability` | `fetch_shortability` per stock, timed, and an unregistered one refused |
//! | `test_shortability_raw_ticks` | Print every item of a generic tick 236 request, with arrival times, for `IBKR_PROBE_SECS` (default 30) per stock |

#![cfg(feature = "ibkr")]
#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration tests: panics are the correct failure mode

use ibapi::{
    accounts::{
        AccountId, AccountSummaryResult, AccountSummaryTags, AccountUpdate, AccountUpdateMulti,
        LedgerOnly,
    },
    contracts::{Contract, Currency, Exchange, SecurityType, Symbol},
    market_data::{MarketDataType, realtime::GenericTick},
    subscriptions::SubscriptionItem,
};
use jiff::{SignedDuration, Timestamp};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use rustrade_execution::{
    AccountEventKind,
    client::{
        ExecutionClient, OrderStatusClient, ShortabilityClient,
        ibkr::{
            ContractConfig, ContractSkipReason, IbkrClient, IbkrConfig, IbkrConnectError,
            SkippedContract,
            contract::{ContractConfigError, ResolveContractError, stock_contract},
        },
    },
    error::{ApiError, ClientError, ConnectivityError, OrderError, UnindexedClientError},
    order::{
        OrderKey, OrderKind, TimeInForce, TrailingOffsetType,
        id::{ClientOrderId, StrategyId},
        request::RequestOpen,
        state::{ActiveOrderState, InactiveOrderState, OrderState},
    },
    position::PositionReport,
};
use rustrade_instrument::{
    Side, asset::name::AssetNameExchange, exchange::ExchangeId, ibkr::ContractRegistryError,
    instrument::name::InstrumentNameExchange,
};
use serial_test::serial;
use std::{
    collections::BTreeMap,
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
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

fn test_client_id_base() -> i32 {
    std::env::var("IBKR_CLIENT_ID")
        .ok()
        .and_then(|id| id.parse().ok())
        .unwrap_or(200)
}

fn test_port() -> u16 {
    std::env::var("IBKR_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(4002)
}

fn test_config(client_id_offset: i32) -> IbkrConfig {
    IbkrConfig::new(
        "127.0.0.1",
        test_port(),
        test_client_id_base() + client_id_offset,
        std::env::var("IBKR_PAPER_ACCOUNT").expect("IBKR_PAPER_ACCOUNT env var required"),
    )
}

/// AAPL resolved through `IbkrConfig::contracts`, so IB's listings, which name contracts by id,
/// can be attributed to it.
fn resolved_aapl_config(client_id_offset: i32) -> IbkrConfig {
    test_config(client_id_offset).with_contracts(vec![ContractConfig {
        name: "AAPL".to_string(),
        symbol: "AAPL".to_string(),
        security_type: "STK".to_string(),
        exchange: "SMART".to_string(),
        currency: "USD".to_string(),
        last_trade_date: None,
        strike: None,
        right: None,
    }])
}

fn aapl_instrument() -> InstrumentNameExchange {
    "AAPL".into()
}

/// AAPL, which registers, then a stock IB has no contract for and a future with no expiry, which
/// do not.
fn partly_registrable_config(client_id_offset: i32) -> IbkrConfig {
    let mut config = resolved_aapl_config(client_id_offset);
    let aapl = config.contracts[0].clone();
    config.contracts.extend([
        ContractConfig {
            name: "NOSUCH".to_string(),
            symbol: "NOSUCHSYMBOLXQZ".to_string(),
            ..aapl.clone()
        },
        ContractConfig {
            name: "ES-NODATE".to_string(),
            symbol: "ES".to_string(),
            security_type: "FUT".to_string(),
            exchange: "CME".to_string(),
            ..aapl
        },
    ]);
    config
}

/// Check `skipped` lists the two contracts [`partly_registrable_config`] cannot register, in
/// config order, and that neither failure is transient.
fn assert_partly_registrable_skips(skipped: &[SkippedContract]) {
    let names: Vec<_> = skipped
        .iter()
        .map(|skip| skip.name.name().as_str())
        .collect();
    assert_eq!(names, ["NOSUCH", "ES-NODATE"], "{skipped:?}");
    assert_eq!(
        skipped[0].reason,
        ContractSkipReason::Resolve(ResolveContractError::NoMatch)
    );
    assert_eq!(
        skipped[1].reason,
        ContractSkipReason::Config(ContractConfigError::MissingLastTradeDate)
    );
    assert!(skipped.iter().all(|skip| !skip.reason.is_transient()));
}

/// Connect to IB, wrapping the blocking call in spawn_blocking.
async fn connect_client(config: IbkrConfig) -> Result<IbkrClient, String> {
    tokio::task::spawn_blocking(move || IbkrClient::connect_sync(config).map_err(|e| e.to_string()))
        .await
        .map_err(|e| format!("task join: {e}"))?
}

// ============================================================================
// Connection Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_connection() {
    init_logging();

    let config = test_config(0);
    let client = connect_client(config).await;

    assert!(client.is_ok(), "Failed to connect: {:?}", client.err());
    let client = client.unwrap();

    assert_eq!(IbkrClient::EXCHANGE, ExchangeId::Ibkr);
    assert_eq!(client.contract_registry().len(), 0);
}

#[tokio::test]
#[ignore]
#[serial]
async fn test_contract_registration() {
    init_logging();

    let config = test_config(1);
    let client = connect_client(config).await.expect("connection failed");
    let aapl_name = aapl_instrument();
    let description = stock_contract("AAPL", "SMART", "USD");

    // A contract IB has not resolved is refused: IB would report its fills by an id it lacks.
    assert_eq!(
        client.register_contract(aapl_name.clone(), description.clone()),
        Err(ContractRegistryError::Unresolved {
            name: aapl_name.clone()
        })
    );
    assert!(client.contract_registry().is_empty());

    let aapl = client
        .resolve_contract(&description)
        .await
        .expect("AAPL must resolve");
    assert!(
        aapl.contract_id > 0,
        "resolved contract has no id: {aapl:?}"
    );
    client
        .register_contract(aapl_name.clone(), aapl.clone())
        .expect("a resolved contract registers");
    assert_eq!(client.contract_registry().len(), 1);
    assert_eq!(
        client
            .contract_registry()
            .get_name_by_con_id(aapl.contract_id),
        Some(aapl_name.clone())
    );

    // The same IB contract cannot be registered under a second name.
    assert!(matches!(
        client.register_contract("AAPL-2".into(), aapl.clone()),
        Err(ContractRegistryError::ContractIdTaken { .. })
    ));

    let unknown = stock_contract("NOSUCHSYMBOLXQZ", "SMART", "USD");
    assert_eq!(
        client.resolve_contract(&unknown).await,
        Err(ResolveContractError::NoMatch)
    );

    // A future with no expiry matches every listed contract month.
    let every_es_month = Contract {
        symbol: Symbol::from("ES"),
        security_type: Some(SecurityType::Future),
        exchange: Exchange::from("CME"),
        currency: Currency::from("USD"),
        ..Contract::default()
    };
    match client.resolve_contract(&every_es_month).await {
        Err(ResolveContractError::Ambiguous { matches }) => {
            println!("ES months: {}", matches.len());
            assert!(matches.len() > 1);
        }
        other => panic!("expected an ambiguous description, got {other:?}"),
    }
}

#[tokio::test]
#[ignore]
#[serial]
async fn test_connect_refuses_a_configured_contract_it_cannot_register() {
    init_logging();

    let refused = tokio::task::spawn_blocking(|| {
        IbkrClient::connect_sync(partly_registrable_config(23)).map(|_| ())
    })
    .await
    .unwrap();
    match refused {
        Err(IbkrConnectError::Contracts(skipped)) => assert_partly_registrable_skips(&skipped),
        other => panic!("expected the bad contracts to fail the connect, got {other:?}"),
    }

    // The refused connect dropped its connection, so the same client ID connects again once IB has
    // processed the close. Until then IB answers that the ID is in use, and nothing else.
    let deadline = Instant::now() + Duration::from_secs(10);
    let client = loop {
        let connected =
            tokio::task::spawn_blocking(|| IbkrClient::connect_sync(resolved_aapl_config(23)))
                .await
                .unwrap();
        match connected {
            Ok(client) => break client,
            Err(IbkrConnectError::ClientIdInUse { .. }) => {
                assert!(Instant::now() < deadline, "the client ID was not freed");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(error) => panic!("expected the client ID to be free or in use, got {error:?}"),
        }
    };
    assert_eq!(client.contract_registry().len(), 1);
}

/// TWS/Gateway refuses a client ID another connection holds, and both connects report it as its
/// own error, naming the ID.
#[tokio::test]
#[ignore]
#[serial]
async fn test_connect_reports_a_client_id_in_use() {
    init_logging();

    let holder = connect_client(test_config(35))
        .await
        .expect("first connection failed");
    let client_id = test_config(35).client_id;

    let refused = tokio::task::spawn_blocking(|| IbkrClient::connect_sync(test_config(35)))
        .await
        .unwrap()
        .map(|_| ());
    assert_eq!(refused, Err(IbkrConnectError::ClientIdInUse { client_id }));

    let refused = tokio::task::spawn_blocking(|| IbkrClient::connect_sync_lenient(test_config(35)))
        .await
        .unwrap()
        .map(|_| ());
    assert_eq!(refused, Err(IbkrConnectError::ClientIdInUse { client_id }));

    drop(holder);
}

#[tokio::test]
#[ignore]
#[serial]
async fn test_lenient_connect_reports_the_contracts_it_skips() {
    init_logging();

    let outcome = tokio::task::spawn_blocking(|| {
        IbkrClient::connect_sync_lenient(partly_registrable_config(24))
    })
    .await
    .unwrap()
    .expect("connection failed");

    assert_partly_registrable_skips(&outcome.skipped);
    let registry = outcome.client.contract_registry();
    assert_eq!(registry.len(), 1);
    assert!(registry.contains(&aapl_instrument()));
}

// ============================================================================
// Account Snapshot Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_fetch_balances() {
    init_logging();

    let config = test_config(2);
    let client = connect_client(config).await.expect("connection failed");

    let assets: Vec<AssetNameExchange> = vec![];
    let before = Timestamp::now();
    let result = client.fetch_balances(&assets).await;
    let after = Timestamp::now();

    assert!(result.is_ok(), "fetch_balances failed: {:?}", result.err());

    let balances = result.unwrap();
    println!("Fetched {} balance(s)", balances.len());
    // A paper account always holds cash.
    assert!(!balances.is_empty(), "no balance returned");
    for balance in &balances {
        // Stamped when the balances were asked for: within the call, never after it.
        assert!(
            before <= balance.time_exchange && balance.time_exchange <= after,
            "{balance:?} not stamped within {before} ..= {after}"
        );
        println!(
            "  {}: total={}, free={}, accrued={:?}",
            balance.asset, balance.balance.total, balance.balance.free, balance.balance.accrued
        );
        // One balance per currency held: the ledger's BASE row is a conversion, not a currency.
        assert_ne!(balance.asset.as_ref(), "BASE", "{balance:?}");
        assert!(
            balance.balance.free <= balance.balance.total,
            "free is capped at total: {balance:?}"
        );
    }
}

/// Balances can be read any number of times on one connection, by one read after another and by
/// several at once on clones, and are what IB's account summary lists.
///
/// The client does not use the summary, since IB answers only two requests for it per connection
/// (error 322 from the third on). The summary is read here on a connection of its own.
#[tokio::test]
#[ignore]
#[serial]
async fn test_balances_read_repeatedly_on_one_connection() {
    init_logging();

    let client = connect_client(test_config(36))
        .await
        .expect("connection failed");
    for n in 0..6 {
        let balances = client.fetch_balances(&[]).await;
        assert!(
            balances.as_ref().is_ok_and(|balances| !balances.is_empty()),
            "read {n}: {:?}",
            balances.err()
        );
    }
    for n in 0..3 {
        let snapshot = client.account_snapshot(&[], &[]).await;
        assert!(
            snapshot.as_ref().is_ok_and(|s| !s.balances.is_empty()),
            "snapshot {n}: {:?}",
            snapshot.err()
        );
    }
    let at_once = futures::future::join_all((0..4).map(|_| {
        let client = client.clone();
        async move { client.fetch_balances(&[]).await }
    }))
    .await;
    for (n, balances) in at_once.into_iter().enumerate() {
        assert!(
            balances.as_ref().is_ok_and(|balances| !balances.is_empty()),
            "read {n} of 4 at once: {:?}",
            balances.err()
        );
    }

    // A balance can change between two reads, so the summary is held against the client's reads
    // on both sides of it, and read again when those differ.
    for attempt in 0..3 {
        let before = totals(&client).await;
        let listed = tokio::task::spawn_blocking(move || summary_totals(37 + attempt))
            .await
            .unwrap();
        if before == totals(&client).await {
            assert!(before == listed, "totals differ from IB's account summary");
            return;
        }
    }
    panic!("the balances changed during each of three comparisons");
}

/// The total of each balance the client reads.
async fn totals(client: &IbkrClient) -> BTreeMap<String, Decimal> {
    let balances = client.fetch_balances(&[]).await.expect("fetch_balances");
    balances
        .into_iter()
        .map(|balance| (balance.asset.to_string(), balance.balance.total))
        .collect()
}

/// Each currency's cash in IB's account summary, read on a connection of its own. Also checks that
/// IB lists each account's `AvailableFunds` where the client looks for it, since the client falls
/// back to an uncapped `free` without it.
fn summary_totals(client_id_offset: i32) -> BTreeMap<String, Decimal> {
    let address = format!("127.0.0.1:{}", test_port());
    let client = ibapi::client::blocking::Client::connect(
        &address,
        test_client_id_base() + client_id_offset,
    )
    .expect("connection failed");

    for account in client.managed_accounts().expect("managed_accounts") {
        let values = client
            .account_updates_multi(LedgerOnly::No)
            .account(account.as_str())
            .subscribe()
            .expect("account_updates_multi");
        let listed = values
            .timeout_iter_data(Duration::from_secs(10))
            .map(|update| update.expect("account values"))
            .take_while(|update| !matches!(update, AccountUpdateMulti::End))
            .any(|update| {
                matches!(update, AccountUpdateMulti::AccountMultiValue(row)
                    if row.key == "AvailableFunds" && row.value.parse::<Decimal>().is_ok())
            });
        assert!(listed, "no AvailableFunds listed for an account");
    }

    let summary = client
        .account_summary("All", &[AccountSummaryTags::LEDGER_ALL])
        .expect("account_summary failed");
    let mut cash = BTreeMap::<String, Decimal>::new();
    for item in summary.timeout_iter_data(Duration::from_secs(10)) {
        match item.expect("account summary") {
            AccountSummaryResult::Summary(row) => {
                let tag = row.tag.strip_prefix("$LEDGER-").unwrap_or(&row.tag);
                if tag == "TotalCashBalance" && row.currency != "BASE" {
                    *cash.entry(row.currency).or_default() += row.value.parse::<Decimal>().unwrap();
                }
            }
            AccountSummaryResult::End => return cash,
        }
    }
    panic!("the account summary did not end");
}

#[tokio::test]
#[ignore]
#[serial]
async fn test_account_snapshot() {
    init_logging();

    let config = test_config(3);
    let client = connect_client(config).await.expect("connection failed");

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
    println!("Instruments: {}", snapshot.instruments.len());
    for snap in &snapshot.instruments {
        println!("  {}: position {:?}", snap.instrument, snap.position);
    }
}

/// `account_snapshot` reports each requested instrument's position as IB's own position listing
/// does: open with IB's signed quantity when the account holds it, flat when it holds none.
///
/// Read against `positions()`, a different IB request from the one the client uses. AAPL and
/// MSFT are requested; at least one must be flat. The open case is checked only while the
/// account holds one of them, as after [`test_open_paper_short`].
#[tokio::test]
#[ignore]
#[serial]
async fn test_account_snapshot_positions_match_ib() {
    init_logging();

    let symbols = ["AAPL", "MSFT"];
    let mut config = resolved_aapl_config(32);
    let aapl = config.contracts[0].clone();
    config.contracts.push(ContractConfig {
        name: "MSFT".to_string(),
        symbol: "MSFT".to_string(),
        ..aapl
    });
    let address = format!("{}:{}", config.host, config.port);

    // IB's listing, summed over the login's accounts as the snapshot is.
    let held = tokio::task::spawn_blocking(move || {
        let client = ibapi::client::blocking::Client::connect(&address, test_client_id_base() + 33)
            .expect("connection failed");
        let subscription = client.positions().expect("positions failed");
        let mut held = std::collections::HashMap::<String, rust_decimal::Decimal>::new();
        for update in subscription.timeout_iter_data(Duration::from_secs(10)) {
            match update.expect("positions subscription failed") {
                ibapi::accounts::PositionUpdate::Position(position) => {
                    if position.contract.security_type == Some(SecurityType::Stock)
                        && position.contract.currency == "USD"
                    {
                        let quantity = rust_decimal::Decimal::try_from(position.position)
                            .expect("a finite position");
                        *held
                            .entry(position.contract.symbol.to_string())
                            .or_default() += quantity;
                    }
                }
                ibapi::accounts::PositionUpdate::End => return held,
            }
        }
        panic!("IB's position listing did not end");
    })
    .await
    .expect("task join");

    let client = connect_client(config).await.expect("connection failed");
    let instruments: Vec<InstrumentNameExchange> =
        symbols.iter().map(|symbol| (*symbol).into()).collect();
    let snapshot = client
        .account_snapshot(&[], &instruments)
        .await
        .expect("account_snapshot failed");

    let mut flat_checked = false;
    let mut open_checked = false;
    for symbol in symbols {
        let quantity = held.get(symbol).copied().unwrap_or_default();
        let reported = &snapshot
            .instruments
            .iter()
            .find(|entry| entry.instrument.name().as_str() == symbol)
            .unwrap_or_else(|| panic!("{symbol} is not in the snapshot: {snapshot:?}"))
            .position;
        println!("{symbol}: IB holds {quantity}, the snapshot reports {reported:?}");
        if quantity.is_zero() {
            assert!(matches!(reported, PositionReport::Flat), "{symbol}");
            flat_checked = true;
        } else {
            assert_eq!(
                reported.open().map(|position| position.quantity),
                Some(quantity),
                "{symbol}"
            );
            open_checked = true;
        }
    }
    assert!(flat_checked, "the account holds every requested instrument");
    if !open_checked {
        println!("No requested instrument is held: the open case was not checked");
    }
}

// ============================================================================
// Open Orders Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_fetch_open_orders() {
    init_logging();

    let config = resolved_aapl_config(4);
    let client = connect_client(config).await.expect("connection failed");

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

/// `account_snapshot`, `fetch_open_orders` and `fetch_trades` refuse a name the contract registry
/// does not hold under that spelling, an unregistered one or a registered one in another case,
/// rather than reading nothing about it. A registered name alongside does not lift the refusal.
#[tokio::test]
#[ignore]
#[serial]
async fn test_filtered_reads_refuse_an_instrument_they_cannot_match() {
    init_logging();

    let client = connect_client(resolved_aapl_config(34))
        .await
        .expect("connection failed");

    for name in ["NOPE", "aapl"] {
        let instruments = [InstrumentNameExchange::from("AAPL"), name.into()];
        let refused = |result: Result<(), UnindexedClientError>, read: &str| match result {
            Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(instrument, _))) => {
                assert_eq!(instrument.as_ref(), name, "{read} refused another name");
            }
            other => panic!("{read} of {name}: expected InstrumentInvalid, got {other:?}"),
        };
        refused(
            client.account_snapshot(&[], &instruments).await.map(drop),
            "account_snapshot",
        );
        refused(
            client.fetch_open_orders(&instruments).await.map(drop),
            "fetch_open_orders",
        );
        let now = Timestamp::now();
        refused(
            client
                .fetch_trades(now - SignedDuration::from_hours(1), now, &instruments)
                .await
                .map(drop),
            "fetch_trades",
        );
    }
}

// ============================================================================
// Order Lifecycle Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_limit_order() {
    init_logging();

    let config = resolved_aapl_config(5);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-strategy");
    let order_cid = ClientOrderId::new(format!("test-order-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(1.00)),
        dec!(1),
        OrderKind::Limit,
        TimeInForce::GoodUntilEndOfDay,
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing limit order: BUY 1 AAPL @ $1.00 (won't fill)");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            // Brief delay before cancel - order is already Submitted so cancel should work
            // immediately, but small buffer avoids racing with IB's internal state machine
            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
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
                Ok(_cancelled) => {
                    println!("Order canceled successfully!");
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

// ============================================================================
// Account Stream Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_account_stream() {
    init_logging();

    let config = test_config(6);
    let client = connect_client(config).await.expect("connection failed");

    let assets: Vec<AssetNameExchange> = vec![];
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let stream_result = client.account_stream(&assets, &instruments).await;

    assert!(
        stream_result.is_ok(),
        "account_stream failed: {:?}",
        stream_result.err()
    );

    let mut stream = stream_result.unwrap();

    println!("Account stream started. Waiting for events (5 second timeout)...");

    let timeout = tokio::time::timeout(Duration::from_secs(5), async {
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

// ============================================================================
// Historical Trades Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_fetch_trades() {
    init_logging();

    let config = resolved_aapl_config(7);
    let client = connect_client(config).await.expect("connection failed");

    let since = Timestamp::now() - SignedDuration::from_hours(24);
    let instruments: Vec<InstrumentNameExchange> = vec![];

    let result = client
        .fetch_trades(since, Timestamp::now(), &instruments)
        .await;

    assert!(result.is_ok(), "fetch_trades failed: {:?}", result.err());

    let read = result.unwrap();
    assert_eq!(read.resume, None, "the venue reads a span whole");
    assert_eq!(read.held_since, None, "a day's span is inside the read");
    let trades = read.trades;
    println!("Trades in last 24h: {}", trades.len());
    for trade in trades.iter().take(5) {
        println!(
            "  {} {} {} @ {} (fees: {:?})",
            trade.time_exchange.strftime("%Y-%m-%d %H:%M:%S"),
            trade.side,
            trade.quantity,
            trade.price,
            trade.fees
        );
    }

    // A span older than the read covers reports where the cover starts.
    let before = Timestamp::now();
    let read = client
        .fetch_trades(
            before - SignedDuration::from_hours(192),
            before,
            &instruments,
        )
        .await
        .expect("fetch_trades over 8 days failed");
    let held_since = read
        .held_since
        .expect("an 8-day span reaches past the read");
    let cover_start = before - SignedDuration::from_hours(120);
    assert!(
        held_since >= cover_start
            && held_since <= Timestamp::now() - SignedDuration::from_hours(120),
        "held_since {held_since} is not 5 days before the read"
    );
}

// ============================================================================
// Order ID Mapping Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_order_id_mapping_cleanup() {
    init_logging();

    let config = test_config(8);
    let client = connect_client(config).await.expect("connection failed");

    assert_eq!(client.pending_execution_count(), 0);

    let cleared_execs = client.clear_stale_executions(Duration::from_secs(3600));
    let cleared_orders = client.clear_stale_order_ids(Duration::from_secs(3600));

    println!("Cleared {} stale executions", cleared_execs);
    println!("Cleared {} stale order IDs", cleared_orders);
}

// ============================================================================
// Edge Case Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

#[tokio::test]
#[ignore]
#[serial]
async fn test_order_without_registered_contract() {
    init_logging();

    let config = test_config(9);
    let client = connect_client(config).await.expect("connection failed");

    let unknown_instrument: InstrumentNameExchange = "UNKNOWN_SYMBOL".into();
    let strategy = StrategyId::new("test-strategy");
    let order_cid = ClientOrderId::new("test-order-unknown");

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &unknown_instrument,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(100.00)),
        dec!(1),
        OrderKind::Limit,
        TimeInForce::GoodUntilEndOfDay,
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key,
        state: request_open,
    };

    let response = client.open_order(open_request).await;

    assert!(
        response.state.is_failed(),
        "Expected rejection for unregistered contract"
    );
    println!("Order correctly rejected: {:?}", response.state);
}

#[tokio::test]
#[ignore]
#[serial]
async fn test_cancel_nonexistent_order() {
    init_logging();

    let config = test_config(10);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();
    let strategy = StrategyId::new("test-strategy");
    let order_cid = ClientOrderId::new("nonexistent-order");

    let cancel_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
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
        "Expected rejection for nonexistent order"
    );
    println!("Cancel correctly rejected: {:?}", response.state.err());
}

// ============================================================================
// Cancelled vs Expired Differentiation Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// Verifies that user-initiated cancel produces `Cancelled` state, not `Expired`.
///
/// This tests the pending_cancels tracking in `make_order_from_status`:
/// - DAY orders cancelled by user → Cancelled (tracked in pending_cancels)
/// - DAY orders expired at market close → Expired (not in pending_cancels)
#[tokio::test]
#[ignore]
#[serial]
async fn test_cancel_produces_cancelled_not_expired() {
    init_logging();

    let config = resolved_aapl_config(11);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let assets: Vec<AssetNameExchange> = vec![];
    let instruments: Vec<InstrumentNameExchange> = vec![];

    // Start account stream to observe order state changes
    let mut stream = client
        .account_stream(&assets, &instruments)
        .await
        .expect("account_stream failed");

    // Place a DAY order at $1 (won't fill)
    let strategy = StrategyId::new("test-cancel-vs-expire");
    let order_cid =
        ClientOrderId::new(format!("cancel-test-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(1.00)),
        dec!(1),
        OrderKind::Limit,
        TimeInForce::GoodUntilEndOfDay, // DAY order - would be Expired if not cancelled
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing DAY limit order: BUY 1 AAPL @ $1.00");
    let response = client.open_order(open_request).await;

    let exchange_order_id = match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Order placed: {:?}", open_state.id);
            open_state.id.clone()
        }
        other => panic!("Expected Open state, got: {:?}", other),
    };

    // Brief delay before cancel
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Cancel the order (this adds to pending_cancels)
    let cancel_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: response.key.strategy.clone(),
        cid: response.key.cid.clone(),
    };

    let cancel_request = rustrade_execution::order::OrderEvent {
        key: cancel_key,
        state: rustrade_execution::order::request::RequestCancel {
            id: Some(exchange_order_id.clone()),
        },
    };

    println!("Cancelling order...");
    let cancel_response = client.cancel_order(cancel_request).await;
    println!("Cancel response: {:?}", cancel_response.state);

    // Collect stream events and find the final order state
    println!("Waiting for stream to emit Cancelled state...");
    let mut found_cancelled = false;
    let mut found_expired = false;

    let timeout_result = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = stream.next().await {
            if let AccountEventKind::OrderSnapshot(snapshot) = &event.kind {
                let order = snapshot.value();
                // Match on order ID to find our order
                if order.order.key.cid == order_cid {
                    println!("Order event: {:?}", order.order.state);
                    match &order.order.state {
                        OrderState::Inactive(InactiveOrderState::Cancelled(_)) => {
                            found_cancelled = true;
                            break;
                        }
                        OrderState::Inactive(InactiveOrderState::Expired(_)) => {
                            found_expired = true;
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
    })
    .await;

    if timeout_result.is_err() {
        println!("Timeout waiting for order state (this may happen if stream doesn't emit)");
    }

    // The key assertion: user cancel should produce Cancelled, not Expired
    if found_cancelled {
        println!("SUCCESS: Order state is Cancelled (correct for user-initiated cancel)");
    } else if found_expired {
        panic!("FAILURE: Order state is Expired (should be Cancelled for user-initiated cancel)");
    } else {
        println!("WARNING: No terminal state observed in stream (cancel_order response was OK)");
    }
}

// ============================================================================
// Stop and Trailing Stop Order Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// Test placing and cancelling a Stop order.
///
/// Uses a Sell Stop with trigger at $0.01 - since AAPL trades far above this,
/// the stop will never trigger and the order remains open for cancellation.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_stop_order() {
    init_logging();

    let config = resolved_aapl_config(12);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-stop-order");
    let order_cid = ClientOrderId::new(format!("stop-order-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // Sell Stop at $0.01 trigger - won't trigger since AAPL >> $0.01
    let request_open = RequestOpen::new(
        Side::Sell,
        None, // Stop orders have no limit price
        dec!(1),
        OrderKind::Stop {
            trigger_price: dec!(0.01),
        },
        TimeInForce::GoodUntilEndOfDay,
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing Stop order: SELL 1 AAPL @ Stop $0.01 (won't trigger)");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Stop order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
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
                Ok(_cancelled) => {
                    println!("Stop order canceled successfully!");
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

/// Test placing and cancelling a Stop-Limit order.
///
/// Uses a Sell StopLimit with trigger at $0.01 and limit at $0.01 -
/// since AAPL trades far above this, the stop will never trigger.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_stop_limit_order() {
    init_logging();

    let config = resolved_aapl_config(13);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-stop-limit-order");
    let order_cid = ClientOrderId::new(format!("stop-limit-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // Sell StopLimit: trigger at $0.01, limit at $0.01 - won't trigger
    let request_open = RequestOpen::new(
        Side::Sell,
        Some(dec!(0.01)), // Limit price (used when stop triggers)
        dec!(1),
        OrderKind::StopLimit {
            trigger_price: dec!(0.01),
        },
        TimeInForce::GoodUntilEndOfDay,
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing StopLimit order: SELL 1 AAPL @ Stop $0.01, Limit $0.01 (won't trigger)");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("StopLimit order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling StopLimit order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(_cancelled) => {
                    println!("StopLimit order canceled successfully!");
                }
                Err(e) => {
                    panic!("Cancel rejected: {:?}", e);
                }
            }
        }
        OrderState::Inactive(e) => {
            panic!("StopLimit order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// Test placing and cancelling a TrailingStop order with percentage offset.
///
/// Uses a Sell TrailingStop with 50% trail - the stop price trails 50% below
/// the highest price seen. Since this creates a very wide trail, the order
/// won't trigger and remains open for cancellation.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_trailing_stop_percentage() {
    init_logging();

    let config = resolved_aapl_config(14);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-trailing-stop-pct");
    let order_cid = ClientOrderId::new(format!(
        "trail-stop-pct-{}",
        Timestamp::now().as_millisecond()
    ));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // Sell TrailingStop with 50% percentage offset - won't trigger
    let request_open = RequestOpen::new(
        Side::Sell,
        None, // Trailing stop orders have no limit price
        dec!(1),
        OrderKind::TrailingStop {
            offset: dec!(50), // 50% trailing offset
            offset_type: TrailingOffsetType::Percentage,
            activation_price: None,
        },
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing TrailingStop order: SELL 1 AAPL @ 50% trail (won't trigger)");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("TrailingStop (percentage) order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling TrailingStop order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(_cancelled) => {
                    println!("TrailingStop (percentage) order canceled successfully!");
                }
                Err(e) => {
                    panic!("Cancel rejected: {:?}", e);
                }
            }
        }
        OrderState::Inactive(e) => {
            panic!("TrailingStop order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// Place a Sell TrailingStopLimit on AAPL with a $200 initial stop and a $1 limit offset, check
/// IB keeps it working, then cancel it.
///
/// The stop starts at $200, far below the market, and the trail (`offset`) is wider than the
/// price, so the stop stays put and the order neither triggers nor fills. IB answers a stop it
/// will not take with `Inactive` a moment after the order is acknowledged, so the order is left
/// working for a few seconds before the cancel, and must then end `Cancelled`.
async fn place_and_cancel_trailing_stop_limit(
    client_id_offset: i32,
    offset: rust_decimal::Decimal,
    offset_type: TrailingOffsetType,
) {
    init_logging();

    let config = resolved_aapl_config(client_id_offset);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-trailing-stop-limit");
    let order_cid = ClientOrderId::new(format!(
        "trail-stop-limit-{}",
        Timestamp::now().as_millisecond()
    ));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    let kind = OrderKind::TrailingStopLimit {
        offset,
        offset_type,
        stop_price: dec!(200),
        limit_offset: dec!(1), // Limit price = stop price - $1
    };
    let request_open = RequestOpen::new(
        Side::Sell,
        None, // The limit follows from the stop and limit_offset
        dec!(1),
        kind,
        TimeInForce::GoodUntilCancelled { post_only: false },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing TrailingStopLimit order: SELL 1 AAPL, {kind} (won't trigger)");

    let response = client.open_order(open_request).await;

    let OrderState::Active(ActiveOrderState::Open(open_state)) = &response.state else {
        panic!("TrailingStopLimit order not open: {:?}", response.state);
    };
    println!("TrailingStopLimit order placed: {:?}", open_state.id);

    // Long enough for IB to reject a stop it will not take.
    tokio::time::sleep(Duration::from_secs(3)).await;

    let cancel_request = rustrade_execution::order::OrderEvent {
        key: OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: &aapl_name,
            strategy: strategy.clone(),
            cid: order_cid.clone(),
        },
        state: rustrade_execution::order::request::RequestCancel {
            id: Some(open_state.id.clone()),
        },
    };
    println!("Canceling TrailingStopLimit order...");
    let cancel_response = client.cancel_order(cancel_request).await;
    assert!(cancel_response.state.is_ok(), "{cancel_response:?}");

    let ended = ended_eventually(
        &client,
        OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: aapl_name.clone(),
            strategy,
            cid: order_cid,
        },
    )
    .await;
    assert!(
        matches!(ended.state, InactiveOrderState::Cancelled(_)),
        "not cancelled: {:?}",
        ended.state
    );
}

/// Test placing and cancelling a TrailingStopLimit order with an absolute ($500) trail.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_trailing_stop_limit_absolute() {
    place_and_cancel_trailing_stop_limit(15, dec!(500), TrailingOffsetType::Absolute).await;
}

/// Test placing and cancelling a TrailingStopLimit order with a percentage (50%) trail.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_trailing_stop_limit_percentage() {
    place_and_cancel_trailing_stop_limit(22, dec!(50), TrailingOffsetType::Percentage).await;
}

// ============================================================================
// Bracket Order Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// Test placing and cancelling a bracket order with OCA linkage.
///
/// Places a bracket order with:
/// - Entry: Buy limit at $1 (won't fill since AAPL >> $1)
/// - Take Profit: Sell limit at $2
/// - Stop Loss: Sell stop at $0.50
///
/// Verifies all three legs are accepted, then cancels the parent which
/// should cascade to cancel the children.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_bracket_order() {
    use rustrade_execution::client::ibkr::BracketOrderRequest;

    init_logging();

    let config = resolved_aapl_config(16);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-bracket-order");
    let parent_cid = ClientOrderId::new(format!("bracket-{}", Timestamp::now().as_millisecond()));

    let request = BracketOrderRequest {
        instrument: aapl_name.clone(),
        strategy: strategy.clone(),
        parent_cid: parent_cid.clone(),
        side: Side::Buy,
        quantity: dec!(1),
        entry_price: dec!(1.00),       // Entry at $1 (won't fill)
        take_profit_price: dec!(2.00), // TP at $2
        stop_loss_price: dec!(0.50),   // SL at $0.50
        time_in_force: TimeInForce::GoodUntilEndOfDay,
    };

    println!("Placing bracket order: BUY 1 AAPL @ $1.00 entry, $2.00 TP, $0.50 SL");

    let result = client.open_bracket_order(request).await;

    // Check parent order
    match &result.parent.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Parent order placed successfully!");
            println!("  Client Order ID: {}", result.parent.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);
        }
        OrderState::Inactive(e) => {
            panic!("Parent order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected parent order state: {:?}", other);
        }
    }

    // Check take profit order
    match &result.take_profit.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Take profit order placed successfully!");
            println!("  Client Order ID: {}", result.take_profit.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);
        }
        OrderState::Inactive(e) => {
            panic!("Take profit order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected take profit order state: {:?}", other);
        }
    }

    // Check stop loss order
    match &result.stop_loss.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("Stop loss order placed successfully!");
            println!("  Client Order ID: {}", result.stop_loss.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);
        }
        OrderState::Inactive(e) => {
            panic!("Stop loss order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected stop loss order state: {:?}", other);
        }
    }

    // Brief delay before cancel
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Cancel the parent order - this should cascade to children via IB's parent_id linkage
    if let OrderState::Active(ActiveOrderState::Open(open_state)) = &result.parent.state {
        let cancel_key = OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: &aapl_name,
            strategy: result.parent.key.strategy.clone(),
            cid: result.parent.key.cid.clone(),
        };

        let cancel_request = rustrade_execution::order::OrderEvent {
            key: cancel_key,
            state: rustrade_execution::order::request::RequestCancel {
                id: Some(open_state.id.clone()),
            },
        };

        println!("Canceling bracket order (parent)...");
        let cancel_response = client.cancel_order(cancel_request).await;

        match &cancel_response.state {
            Ok(_cancelled) => {
                println!("Bracket order canceled successfully!");
                println!("  (Children should be auto-cancelled by IB via parent_id linkage)");
            }
            Err(e) => {
                panic!("Cancel rejected: {:?}", e);
            }
        }
    }
}

/// Test that bracket order OCA group is set correctly.
///
/// This test verifies the OCA linkage by checking that when we fetch open orders,
/// the TP and SL orders share the same OCA group identifier.
#[tokio::test]
#[ignore]
#[serial]
async fn test_bracket_order_oca_group_linkage() {
    use rustrade_execution::client::ibkr::BracketOrderRequest;

    init_logging();

    let config = resolved_aapl_config(17);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-bracket-oca");
    let parent_cid =
        ClientOrderId::new(format!("bracket-oca-{}", Timestamp::now().as_millisecond()));

    let request = BracketOrderRequest {
        instrument: aapl_name.clone(),
        strategy: strategy.clone(),
        parent_cid: parent_cid.clone(),
        side: Side::Buy,
        quantity: dec!(1),
        entry_price: dec!(1.00),
        take_profit_price: dec!(2.00),
        stop_loss_price: dec!(0.50),
        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
    };

    println!("Placing bracket order to verify OCA linkage...");
    let result = client.open_bracket_order(request).await;

    // Verify all three are active
    assert!(
        matches!(result.parent.state, OrderState::Active(_)),
        "Parent should be active"
    );
    assert!(
        matches!(result.take_profit.state, OrderState::Active(_)),
        "TP should be active"
    );
    assert!(
        matches!(result.stop_loss.state, OrderState::Active(_)),
        "SL should be active"
    );

    println!("All three legs placed successfully.");
    println!("  Parent CID: {}", result.parent.key.cid);
    println!(
        "  TP CID: {} (should end with _tp)",
        result.take_profit.key.cid
    );
    println!(
        "  SL CID: {} (should end with _sl)",
        result.stop_loss.key.cid
    );

    // Verify CID naming convention
    assert!(
        result.take_profit.key.cid.0.ends_with("_tp"),
        "TP CID should end with _tp"
    );
    assert!(
        result.stop_loss.key.cid.0.ends_with("_sl"),
        "SL CID should end with _sl"
    );

    // Brief delay before cleanup
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Cleanup: cancel the parent
    if let OrderState::Active(ActiveOrderState::Open(open_state)) = &result.parent.state {
        let cancel_key = OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: &aapl_name,
            strategy: result.parent.key.strategy.clone(),
            cid: result.parent.key.cid.clone(),
        };

        let cancel_request = rustrade_execution::order::OrderEvent {
            key: cancel_key,
            state: rustrade_execution::order::request::RequestCancel {
                id: Some(open_state.id.clone()),
            },
        };

        let _ = client.cancel_order(cancel_request).await;
        println!("Cleanup: bracket order cancelled.");
    }
}

// ============================================================================
// Extended Time-in-Force Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// Test placing and cancelling a Good-Till-Date (GTD) order.
///
/// Uses a limit order with expiry set to tomorrow. The order won't fill at $1
/// and will be cancelled before expiry.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_and_cancel_gtd_order() {
    init_logging();

    let config = resolved_aapl_config(18);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-gtd-order");
    let order_cid = ClientOrderId::new(format!("gtd-order-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // GTD order expiring tomorrow at 23:59:59 UTC
    let expiry = Timestamp::now() + SignedDuration::from_hours(24);
    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(1.00)),
        dec!(1),
        OrderKind::Limit,
        TimeInForce::GoodTillDate { expiry },
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!(
        "Placing GTD limit order: BUY 1 AAPL @ $1.00, expires {}",
        expiry.strftime("%Y-%m-%d %H:%M:%S UTC")
    );

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("GTD order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling GTD order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(_cancelled) => {
                    println!("GTD order canceled successfully!");
                }
                Err(e) => {
                    panic!("Cancel rejected: {:?}", e);
                }
            }
        }
        OrderState::Inactive(e) => {
            panic!("GTD order rejected: {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// A new client under `resolved_aapl_config(client_id_offset)`, once IB has released the API
/// client id of the one just disconnected, which takes it a moment.
async fn reconnect(client_id_offset: i32) -> IbkrClient {
    let mut restarted = Err(String::new());
    for _ in 0..15 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        restarted = connect_client(resolved_aapl_config(client_id_offset)).await;
        if restarted.is_ok() {
            break;
        }
    }
    restarted.expect("reconnection failed")
}

/// A good-till-date order's expiry, parsed from what IB lists, reads back as the instant it was
/// placed with: from IB's open orders, by a new client under the same API client id after a
/// restart, and from IB's completed orders once it is cancelled, by another new client.
///
/// Each read is a client's first read of an order it has never seen, which is the read that parses
/// IB's good-till-date. Once a client has placed or adopted an order, it answers from what it
/// tracks.
///
/// The expiry is five days out: IB rejects a good-till-date that falls before the next market
/// open (error 201, "Order will be expired before market opens"), which two days out from a Friday
/// evening does. Run in the days before a daylight saving change in the session's zone, five days
/// is also long enough to cross it, which reads the expiry across the change of offset. That
/// happens only when the test is run in such a window; the test does not control it.
#[tokio::test]
#[ignore]
#[serial]
async fn test_gtd_expiry_reads_back_after_a_restart() {
    init_logging();

    let aapl = aapl_instrument();
    let strategy = StrategyId::new("test-gtd-read-back");
    let client = connect_client(resolved_aapl_config(30))
        .await
        .expect("connection failed");

    // Whole seconds: IB's good-till-date carries no finer precision.
    let expiry = Timestamp::new(
        (Timestamp::now() + SignedDuration::from_hours(120)).as_second(),
        0,
    )
    .unwrap();
    let time_in_force = TimeInForce::GoodTillDate { expiry };
    let cid = ClientOrderId::new(format!(
        "gtd-read-back-{}",
        Timestamp::now().as_millisecond()
    ));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: strategy.clone(),
        cid: cid.clone(),
    };
    println!("Placing GTD limit order: BUY 1 AAPL @ $1.00, expires {expiry}");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                time_in_force,
            ),
        })
        .await;
    assert!(
        matches!(placed.state, OrderState::Active(ActiveOrderState::Open(_))),
        "{placed:?}"
    );

    // A restart: a new client under the same API client id, which has never seen the order.
    client.disconnect();
    let restarted = reconnect(30).await;

    let open = restarted
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    let listed = open
        .iter()
        .find(|order| order.key.cid == cid)
        .expect("the order is listed under its client order id");
    println!("Listed after the restart: {:?}", listed.time_in_force);

    // Orders an earlier, failed run left open.
    for leftover in open
        .iter()
        .filter(|order| order.key.cid != cid && order.key.cid.0.starts_with("gtd-read-back-"))
    {
        let _ = restarted
            .cancel_order(rustrade_execution::order::OrderEvent {
                key: OrderKey {
                    cid: leftover.key.cid.clone(),
                    ..key.clone()
                },
                state: rustrade_execution::order::request::RequestCancel { id: None },
            })
            .await;
    }

    let cancelled = restarted
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: rustrade_execution::order::request::RequestCancel { id: None },
        })
        .await;
    assert!(cancelled.state.is_ok(), "{cancelled:?}");
    // Asserted after the cancel, so a wrong read does not leave the order working.
    assert_eq!(
        listed.time_in_force, time_in_force,
        "read from IB's open orders"
    );

    // Another restart, since the client that adopted the order answers from what it tracks.
    restarted.disconnect();
    let restarted = reconnect(30).await;
    let ended = ended_eventually(
        &restarted,
        OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: aapl.clone(),
            strategy,
            cid,
        },
    )
    .await;
    assert!(
        matches!(ended.state, InactiveOrderState::Cancelled(_)),
        "{:?}",
        ended.state
    );
    assert_eq!(
        ended.time_in_force, time_in_force,
        "read from IB's completed orders"
    );
}

/// An order modified in place while no client of its API client id is connected, as by hand while
/// the gateway is logged out, is reported with its new terms after a restart: by the open-order
/// listing, and on the account stream, whose report of the status IB sends after its copy of the
/// listed order states them.
///
/// The modify is made by a raw `ibapi` client under the same API client id, since IB lets no other
/// API client modify the order. The first listing reads the order back and adopts it; the second
/// is copied onto the stream with the order tracked, so the stream restates it. Outside regular
/// trading hours too: the order rests far from the market.
#[tokio::test]
#[ignore]
#[serial]
async fn test_a_modify_made_away_is_reported_after_a_restart() {
    use ibapi::orders::{Orders, PlaceOrder};
    use rustrade_execution::order::report::ReportedTerms;
    const OFFSET: i32 = 34;

    init_logging();
    let aapl = aapl_instrument();
    let strategy = StrategyId::new("test-modify-read-back");
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    let cid = ClientOrderId::new(format!(
        "modify-read-back-{}",
        Timestamp::now().as_millisecond()
    ));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: strategy.clone(),
        cid: cid.clone(),
    };
    println!("Placing limit order: BUY 1 AAPL @ $1.00 GTC");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    assert!(
        matches!(placed.state, OrderState::Active(ActiveOrderState::Open(_))),
        "{placed:?}"
    );
    client.disconnect();

    // The modify, by a raw client under the same API client id once IB has released it.
    let config = resolved_aapl_config(OFFSET);
    let address = format!("{}:{}", config.host, config.port);
    let order_ref = cid.0.to_string();
    let modified = tokio::task::spawn_blocking(move || {
        let raw = (0..15)
            .find_map(|_| {
                std::thread::sleep(Duration::from_secs(1));
                ibapi::client::blocking::Client::connect(&address, config.client_id).ok()
            })
            .expect("raw connection failed");
        let data = raw
            .open_orders()
            .expect("open_orders failed")
            .timeout_iter_data(Duration::from_secs(10))
            .find_map(|item| match item {
                Ok(Orders::OpenOrder(data)) if data.order.order_ref == order_ref => Some(data),
                _ => None,
            })
            .expect("the order is listed");
        let mut order = data.order.clone();
        order.limit_price = Some(1.01);
        order.total_quantity = 2.0;
        println!(
            "Modifying IB order {} to BUY 2 @ $1.01",
            data.order.order_id
        );
        raw.place_order(data.order.order_id, &data.contract, &order)
            .expect("modify failed")
            .timeout_iter_data(Duration::from_secs(10))
            .any(|item| {
                matches!(item, Ok(PlaceOrder::OpenOrder(data))
                    if data.order.limit_price == Some(1.01) && data.order.total_quantity == 2.0)
            })
    })
    .await
    .unwrap();

    let restarted = reconnect(OFFSET).await;
    let mut stream = restarted
        .account_stream(&[], &[])
        .await
        .expect("account_stream failed");
    let open = restarted
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    let listed = open.iter().find(|order| order.key.cid == cid).cloned();
    println!(
        "Listed after the restart: {:?}",
        listed
            .as_ref()
            .map(|order| (order.price, order.quantity, order.time_in_force))
    );
    // Now tracked: this listing's copy on the stream restates the order.
    restarted
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("second fetch_open_orders failed");
    let stated = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = stream.next().await {
            if let AccountEventKind::OrderSnapshot(snapshot) = &event.kind {
                let report = snapshot.value();
                if report.order.key.cid == cid && !report.reported.is_none() {
                    return Some(report.clone());
                }
            }
        }
        None
    })
    .await
    .ok()
    .flatten();
    println!(
        "Stated on the stream: {:?}",
        stated
            .as_ref()
            .map(|report| (report.reported, report.order.price, report.order.quantity))
    );

    // Orders an earlier, failed run left open.
    for leftover in open
        .iter()
        .filter(|order| order.key.cid != cid && order.key.cid.0.starts_with("modify-read-back-"))
    {
        let _ = restarted
            .cancel_order(rustrade_execution::order::OrderEvent {
                key: OrderKey {
                    cid: leftover.key.cid.clone(),
                    ..key.clone()
                },
                state: rustrade_execution::order::request::RequestCancel { id: None },
            })
            .await;
    }
    let cancelled = restarted
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: rustrade_execution::order::request::RequestCancel { id: None },
        })
        .await;
    assert!(cancelled.state.is_ok(), "{cancelled:?}");

    // Asserted after the cancel, so a failure does not leave the order working.
    assert!(modified, "IB answered the modify with the new terms");
    let listed = listed.expect("the order is listed under its client order id");
    assert_eq!(listed.price, Some(dec!(1.01)), "the listing's price");
    assert_eq!(listed.quantity, dec!(2), "the listing's quantity");
    let stated = stated.expect("the stream states the order's terms");
    assert_eq!(stated.reported, ReportedTerms::ALL);
    assert_eq!(stated.order.price, Some(dec!(1.01)));
    assert_eq!(stated.order.quantity, dec!(2));
    assert_eq!(
        stated.order.time_in_force,
        TimeInForce::GoodUntilCancelled { post_only: false }
    );
}

/// Test placing a Market-on-Open (MOO) order during pre-market.
///
/// Note: This test is timing-sensitive - it should be run during pre-market hours
/// (before 9:30 AM ET) for the order to be accepted. Running during regular hours
/// will result in rejection.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_moo_order_premarket() {
    init_logging();

    let config = resolved_aapl_config(19);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-moo-order");
    let order_cid = ClientOrderId::new(format!("moo-order-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // Market-on-Open order - only valid during pre-market
    let request_open = RequestOpen::new(
        Side::Buy,
        None, // Market orders have no limit price
        dec!(1),
        OrderKind::Market,
        TimeInForce::AtOpen,
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing MOO order: BUY 1 AAPL at market open");
    println!("Note: This test should be run during pre-market hours");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("MOO order placed successfully (pre-market)!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            // Cancel immediately to avoid execution at open
            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling MOO order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(_) => println!("MOO order canceled successfully!"),
                Err(e) => panic!("Cancel rejected: {:?}", e),
            }
        }
        OrderState::Inactive(e) => {
            // This is expected if running outside pre-market hours
            println!("MOO order rejected (expected if not pre-market): {:?}", e);
            println!("Test is timing-sensitive - run during pre-market for success");
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

/// Test placing a Limit-on-Open (LOO) order during pre-market.
///
/// Similar to MOO but with a limit price. The order will only fill if the
/// opening price is at or below the limit.
#[tokio::test]
#[ignore]
#[serial]
async fn test_place_loo_order_premarket() {
    init_logging();

    let config = resolved_aapl_config(20);
    let client = connect_client(config).await.expect("connection failed");

    let aapl_name = aapl_instrument();

    let strategy = StrategyId::new("test-loo-order");
    let order_cid = ClientOrderId::new(format!("loo-order-{}", Timestamp::now().as_millisecond()));

    let order_key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl_name,
        strategy: strategy.clone(),
        cid: order_cid.clone(),
    };

    // Limit-on-Open at $1 - won't fill
    let request_open = RequestOpen::new(
        Side::Buy,
        Some(dec!(1.00)),
        dec!(1),
        OrderKind::Limit,
        TimeInForce::AtOpen,
    );

    let open_request = rustrade_execution::order::OrderEvent {
        key: order_key.clone(),
        state: request_open,
    };

    println!("Placing LOO order: BUY 1 AAPL @ $1.00 at market open");

    let response = client.open_order(open_request).await;

    match &response.state {
        OrderState::Active(ActiveOrderState::Open(open_state)) => {
            println!("LOO order placed successfully!");
            println!("  Client Order ID: {}", response.key.cid);
            println!("  Exchange Order ID: {:?}", open_state.id);

            tokio::time::sleep(Duration::from_millis(100)).await;

            let cancel_key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl_name,
                strategy: response.key.strategy.clone(),
                cid: response.key.cid.clone(),
            };

            let cancel_request = rustrade_execution::order::OrderEvent {
                key: cancel_key,
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(open_state.id.clone()),
                },
            };

            println!("Canceling LOO order...");
            let cancel_response = client.cancel_order(cancel_request).await;

            match &cancel_response.state {
                Ok(_) => println!("LOO order canceled successfully!"),
                Err(e) => panic!("Cancel rejected: {:?}", e),
            }
        }
        OrderState::Inactive(e) => {
            println!("LOO order rejected (may be timing-related): {:?}", e);
        }
        other => {
            panic!("Unexpected order state: {:?}", other);
        }
    }
}

// ============================================================================
// Orders by client order id — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// How the order under `key` ended, once IB lists it completed.
async fn ended_eventually(
    client: &IbkrClient,
    key: rustrade_execution::order::UnindexedOrderKey,
) -> rustrade_execution::order::UnindexedInactiveOrder {
    for _ in 0..20 {
        let mut ended = client
            .fetch_ended_orders(std::slice::from_ref(&key))
            .await
            .expect("fetch_ended_orders failed");
        if let Some(order) = ended.pop() {
            println!("Ended: {order:?}");
            assert!(ended.is_empty());
            return order;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("{} never listed completed", key.cid);
}

/// An order carries its client order id to IB, so the account snapshot lists it under that id, a
/// new client under the same API client id finds it after a restart and can cancel it, and
/// `fetch_ended_orders` reports how it ended. A client order id IB would reject is refused before
/// anything is sent.
#[tokio::test]
#[ignore]
#[serial]
async fn test_orders_found_by_client_order_id_across_a_restart() {
    init_logging();

    let aapl = aapl_instrument();
    let strategy = StrategyId::new("test-strategy");
    let client = connect_client(resolved_aapl_config(21))
        .await
        .expect("connection failed");

    let refused = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl,
                strategy: strategy.clone(),
                cid: ClientOrderId::new("ordre-\u{e9}"),
            },
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    assert!(
        matches!(
            refused.state,
            OrderState::Inactive(InactiveOrderState::OpenFailed(_))
        ),
        "{refused:?}"
    );

    let cid = ClientOrderId::new(format!("restart-{}", Timestamp::now().as_millisecond()));
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl,
                strategy: strategy.clone(),
                cid: cid.clone(),
            },
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    assert!(
        matches!(placed.state, OrderState::Active(ActiveOrderState::Open(_))),
        "{placed:?}"
    );

    let snapshot = client
        .account_snapshot(&[], std::slice::from_ref(&aapl))
        .await
        .expect("account_snapshot failed");
    let entry = snapshot
        .instruments
        .iter()
        .find(|entry| entry.instrument == aapl)
        .expect("AAPL has an open order");
    println!(
        "AAPL: {} order(s), complete: {}",
        entry.orders.len(),
        entry.orders_complete
    );
    assert!(
        entry.orders.iter().any(|order| order.order.key.cid == cid),
        "{entry:?}"
    );
    assert!(entry.orders_complete, "{entry:?}");

    // An order this client placed and cancelled ended with nothing filled: no execution of it in
    // a read that covers its whole life.
    let placed_here = ClientOrderId::new(format!(
        "restart-here-{}",
        Timestamp::now().as_millisecond()
    ));
    let order = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl,
                strategy: strategy.clone(),
                cid: placed_here.clone(),
            },
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
        })
        .await;
    assert!(
        matches!(order.state, OrderState::Active(ActiveOrderState::Open(_))),
        "{order:?}"
    );
    let cancelled = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl,
                strategy: strategy.clone(),
                cid: placed_here.clone(),
            },
            state: rustrade_execution::order::request::RequestCancel { id: None },
        })
        .await;
    assert!(cancelled.state.is_ok(), "{cancelled:?}");
    let ended = ended_eventually(
        &client,
        OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: aapl.clone(),
            strategy: strategy.clone(),
            cid: placed_here,
        },
    )
    .await;
    let InactiveOrderState::Cancelled(cancelled) = &ended.state else {
        panic!("not cancelled: {:?}", ended.state);
    };
    assert_eq!(cancelled.filled_quantity, Some(rust_decimal::Decimal::ZERO));

    // A restart: a new client under the same API client id, which has never seen the order.
    // `disconnect` closes the socket, and IB then takes a moment to release the id.
    client.disconnect();
    let restarted = reconnect(21).await;

    let open = restarted
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    let listed = open
        .iter()
        .find(|order| order.key.cid == cid)
        .expect("the order is listed under its client order id");
    assert_eq!(listed.kind, OrderKind::Limit);
    assert_eq!(listed.price, Some(dec!(1.00)));

    // Orders an earlier, failed run left open.
    for leftover in open
        .iter()
        .filter(|order| order.key.cid != cid && order.key.cid.0.starts_with("restart-"))
    {
        let _ = restarted
            .cancel_order(rustrade_execution::order::OrderEvent {
                key: OrderKey {
                    exchange: ExchangeId::Ibkr,
                    instrument: &aapl,
                    strategy: strategy.clone(),
                    cid: leftover.key.cid.clone(),
                },
                state: rustrade_execution::order::request::RequestCancel { id: None },
            })
            .await;
    }

    let cancelled = restarted
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &aapl,
                strategy: strategy.clone(),
                cid: cid.clone(),
            },
            state: rustrade_execution::order::request::RequestCancel { id: None },
        })
        .await;
    assert!(cancelled.state.is_ok(), "{cancelled:?}");

    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: aapl.clone(),
        strategy,
        cid: cid.clone(),
    };
    let ended = ended_eventually(&restarted, key.clone()).await;
    assert_eq!(ended.key, key);
    let InactiveOrderState::Cancelled(cancelled) = &ended.state else {
        panic!("not cancelled: {:?}", ended.state);
    };
    // Adopted, so when it was placed, and so whether the executions read covers its life, is
    // unknown.
    assert_eq!(cancelled.filled_quantity, None);

    let unknown = OrderKey {
        cid: ClientOrderId::new("never-placed"),
        ..key
    };
    assert!(
        restarted
            .fetch_ended_orders(&[unknown])
            .await
            .expect("fetch_ended_orders failed")
            .is_empty()
    );
}

// ============================================================================
// Connection Loss Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// A TCP relay between the client and IB Gateway that stands in for a dropped socket:
/// [`cut`](Self::cut) closes every relayed connection and refuses new ones until
/// [`restore`](Self::restore). The accepting thread lives until the test process ends.
struct CuttableRelay {
    port: u16,
    refusing: Arc<AtomicBool>,
    live: Arc<Mutex<Vec<TcpStream>>>,
}

impl CuttableRelay {
    fn start(upstream_port: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the relay");
        let port = listener.local_addr().expect("relay address").port();
        let refusing = Arc::new(AtomicBool::new(false));
        let live = Arc::new(Mutex::new(Vec::new()));
        let (accept_refusing, accept_live) = (Arc::clone(&refusing), Arc::clone(&live));
        std::thread::spawn(move || {
            for inbound in listener.incoming().flatten() {
                // Checked under the lock `cut` takes, so no connection is relayed past a cut.
                let mut live = accept_live.lock().unwrap();
                // Dropping the connection closes it, so the client's reconnect attempt fails.
                if accept_refusing.load(Ordering::SeqCst) {
                    continue;
                }
                let Ok(upstream) = TcpStream::connect(("127.0.0.1", upstream_port)) else {
                    continue;
                };
                live.push(inbound.try_clone().unwrap());
                live.push(upstream.try_clone().unwrap());
                relay_one_way(inbound.try_clone().unwrap(), upstream.try_clone().unwrap());
                relay_one_way(upstream, inbound);
            }
        });
        Self {
            port,
            refusing,
            live,
        }
    }

    fn cut(&self) {
        let mut live = self.live.lock().unwrap();
        self.refusing.store(true, Ordering::SeqCst);
        for stream in live.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn restore(&self) {
        self.refusing.store(false, Ordering::SeqCst);
    }
}

/// Copy `from` to `to` on a thread of its own until either side closes, then close both.
fn relay_one_way(mut from: TcpStream, mut to: TcpStream) {
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut from, &mut to);
        let _ = to.shutdown(Shutdown::Both);
        let _ = from.shutdown(Shutdown::Both);
    });
}

/// Check `read` failed with a transient [`ConnectivityError::Socket`].
fn assert_dropped<T: std::fmt::Debug>(read: &str, result: Result<T, UnindexedClientError>) {
    match result {
        Err(error @ ClientError::Connectivity(ConnectivityError::Socket(_))) => {
            assert!(error.is_transient(), "{read}: {error:?}");
        }
        other => panic!("{read} while the connection is down: {other:?}"),
    }
}

/// While `ibapi` reconnects after a dropped connection, every account read fails with a transient
/// `Connectivity` error, at once, and a read succeeds again once it has reconnected. Opening the
/// account stream sends nothing, so it succeeds during the drop.
/// On a client that has shut down, the reads fail with `Internal`, which a retry cannot clear.
#[tokio::test]
#[ignore]
#[serial]
async fn test_account_reads_while_the_connection_is_down() {
    init_logging();

    let relay = CuttableRelay::start(test_port());
    let mut config = resolved_aapl_config(31);
    config.port = relay.port;
    let client = connect_client(config)
        .await
        .expect("connect through the relay");
    let aapl = aapl_instrument();
    let instruments = std::slice::from_ref(&aapl);
    client
        .fetch_balances(&[])
        .await
        .expect("fetch_balances before the drop");

    relay.cut();
    // The client may not have seen the drop yet, so the first read that fails is checked.
    let deadline = Instant::now() + Duration::from_secs(10);
    let first = loop {
        match client.fetch_balances(&[]).await {
            Err(error) => break Err::<(), _>(error),
            Ok(_) => {
                assert!(
                    Instant::now() < deadline,
                    "reads still succeed after the cut"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    assert_dropped("fetch_balances", first);
    let started = Instant::now();
    assert_dropped(
        "account_snapshot",
        client.account_snapshot(&[], instruments).await,
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "account_snapshot waited {:?} for the reconnect",
        started.elapsed()
    );
    assert_dropped(
        "fetch_open_orders",
        client.fetch_open_orders(instruments).await,
    );
    let now = Timestamp::now();
    assert_dropped(
        "fetch_trades",
        client
            .fetch_trades(now - SignedDuration::from_hours(1), now, instruments)
            .await,
    );
    let never_placed = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: aapl.clone(),
        strategy: StrategyId::new("test-strategy"),
        cid: ClientOrderId::new("never-placed-drop"),
    };
    assert_dropped(
        "fetch_ended_orders",
        client
            .fetch_ended_orders(std::slice::from_ref(&never_placed))
            .await,
    );
    let stream = client.account_stream(&[], instruments).await;
    assert!(
        stream.is_ok(),
        "account_stream during the drop: {:?}",
        stream.err()
    );
    drop(stream);

    relay.restore();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match client.fetch_balances(&[]).await {
            Ok(_) => break,
            Err(error) => {
                assert!(
                    error.is_transient(),
                    "fetch_balances while reconnecting: {error:?}"
                );
                assert!(
                    Instant::now() < deadline,
                    "no reconnect within 60 s: {error:?}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    client
        .fetch_open_orders(instruments)
        .await
        .expect("fetch_open_orders after the reconnect");
    client
        .account_snapshot(&[], instruments)
        .await
        .expect("account_snapshot after the reconnect");

    client.disconnect();
    let shut_down = client.fetch_balances(&[]).await;
    assert!(
        matches!(&shut_down, Err(ClientError::Internal(_))),
        "fetch_balances after disconnect: {shut_down:?}"
    );
    assert!(!shut_down.unwrap_err().is_transient());
    let snapshot = client.account_snapshot(&[], instruments).await;
    assert!(
        matches!(&snapshot, Err(ClientError::Internal(_))),
        "account_snapshot after disconnect: {:?}",
        snapshot.as_ref().err()
    );
    let stream = client.account_stream(&[], instruments).await;
    assert!(
        matches!(&stream, Err(ClientError::Internal(_))),
        "account_stream after disconnect: {:?}",
        stream.as_ref().err()
    );
}

// ============================================================================
// Account Value Tests — Tier 0: Paper Account Only (FREE)
// ============================================================================

/// Print every item `next` (a subscription's `next_timeout`) hands out until `is_end` says the
/// listing is complete, or it falls silent for 10 s.
fn print_until_end<T: std::fmt::Debug>(
    label: &str,
    next: impl Fn(Duration) -> Option<Result<SubscriptionItem<T>, ibapi::Error>>,
    is_end: impl Fn(&T) -> bool,
) {
    while let Some(item) = next(Duration::from_secs(10)) {
        match item {
            Ok(SubscriptionItem::Data(data)) if is_end(&data) => return,
            Ok(item) => println!("{label}: {item:?}"),
            Err(e) => {
                println!("{label}: error {e}");
                return;
            }
        }
    }
    println!("{label}: no end of the listing within 10 s");
}

/// Prints every tag IB's account summary sends, `$LEDGER:ALL` included, then every value and
/// position the account updates send, so which source carries which figure, and its sign, can be
/// read off. Asserts nothing.
#[test]
#[ignore]
#[serial]
fn test_account_values_raw() {
    init_logging();

    let config = test_config(27);
    let client = ibapi::client::blocking::Client::connect(
        &format!("{}:{}", config.host, config.port),
        config.client_id,
    )
    .expect("connection failed");
    let account = AccountId(config.account);

    let summary = client
        .account_summary("All", AccountSummaryTags::ALL)
        .expect("account_summary failed");
    print_until_end(
        "summary",
        |wait| summary.next_timeout(wait),
        |item| matches!(item, AccountSummaryResult::End),
    );
    summary.cancel();

    let updates = client
        .account_updates(&account)
        .expect("account_updates failed");
    print_until_end(
        "update",
        |wait| updates.next_timeout(wait),
        |item| matches!(item, AccountUpdate::End),
    );
    updates.cancel();
}

/// Prints the time zone IB Gateway gave in the connection handshake, then the time text, exactly
/// as sent, of each execution of the last 7 days and of each completed order, so the formats the
/// time parsing must read can be seen. Read only: it places nothing, and prints no account id or
/// amount. Asserts nothing.
#[test]
#[ignore]
#[serial]
fn test_event_time_formats_raw() {
    init_logging();

    let config = test_config(28);
    let client = ibapi::client::blocking::Client::connect(
        &format!("{}:{}", config.host, config.port),
        config.client_id,
    )
    .expect("connection failed");
    println!(
        "session: time_zone {:?}, connection_time {:?}",
        client.time_zone(),
        client.connection_time()
    );

    let executions = client
        .executions(ibapi::orders::ExecutionFilter {
            last_n_days: 7,
            ..Default::default()
        })
        .expect("executions failed");
    let mut count = 0;
    while let Some(item) = executions.next_timeout(Duration::from_secs(10)) {
        match item {
            Ok(SubscriptionItem::Data(ibapi::orders::Executions::ExecutionData(data))) => {
                count += 1;
                println!(
                    "execution: {:?} {} {} time {:?}",
                    data.contract.security_type,
                    data.contract.symbol,
                    data.execution.exchange,
                    data.execution.time
                );
            }
            Ok(SubscriptionItem::Data(_)) => {}
            Ok(item) => {
                println!("executions: {item:?}");
                break;
            }
            Err(e) => {
                println!("executions: error {e}");
                break;
            }
        }
    }
    println!("executions: {count} listed");
    executions.cancel();

    let completed = client
        .completed_orders(ibapi::orders::ApiOnly::No)
        .expect("completed_orders failed");
    let mut count = 0;
    while let Some(item) = completed.next_timeout(Duration::from_secs(10)) {
        match item {
            Ok(SubscriptionItem::Data(data)) => {
                count += 1;
                println!(
                    "completed: {:?} {} status {:?} completed_time {:?}",
                    data.contract.security_type,
                    data.contract.symbol,
                    data.order_state.completed_status,
                    data.order_state.completed_time
                );
            }
            Ok(item) => {
                println!("completed: {item:?}");
                break;
            }
            Err(e) => {
                println!("completed: error {e}");
                break;
            }
        }
    }
    println!("completed: {count} listed");
}

/// The stock and quantity [`test_open_paper_short`] and [`test_close_paper_short`] trade.
fn paper_short() -> (String, rust_decimal::Decimal) {
    let symbol = std::env::var("IBKR_SHORT_SYMBOL").unwrap_or_else(|_| "AAPL".to_string());
    let quantity = std::env::var("IBKR_SHORT_QTY")
        .map(|qty| qty.parse().expect("IBKR_SHORT_QTY is not a number"))
        .unwrap_or(dec!(100));
    (symbol, quantity)
}

/// Place a market order for the [`paper_short`] stock, then print the position once IB has had a
/// few seconds to fill it.
async fn fill_paper_short_order(side: Side, client_id_offset: i32) {
    init_logging();

    let (symbol, quantity) = paper_short();
    let config = test_config(client_id_offset).with_contracts(vec![ContractConfig {
        name: symbol.clone(),
        symbol: symbol.clone(),
        security_type: "STK".to_string(),
        exchange: "SMART".to_string(),
        currency: "USD".to_string(),
        last_trade_date: None,
        strike: None,
        right: None,
    }]);
    let client = connect_client(config).await.expect("connection failed");
    let instrument = InstrumentNameExchange::from(symbol.as_str());
    let strategy = StrategyId::new("paper-short");

    let response = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: &instrument,
                strategy: strategy.clone(),
                cid: ClientOrderId::new(format!(
                    "paper-short-{side:?}-{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                )),
            },
            state: RequestOpen::new(
                side,
                None,
                quantity,
                OrderKind::Market,
                TimeInForce::GoodUntilEndOfDay,
            ),
        })
        .await;
    println!(
        "{side:?} {quantity} {symbol} at market: {:?}",
        response.state
    );
    assert!(
        matches!(response.state, OrderState::Active(_)),
        "{:?}",
        response.state
    );
    tokio::time::sleep(Duration::from_secs(5)).await;

    let snapshot = client
        .account_snapshot(&[], std::slice::from_ref(&instrument))
        .await
        .expect("account_snapshot failed");
    for instrument in &snapshot.instruments {
        println!(
            "{}: position {:?}",
            instrument.instrument, instrument.position
        );
    }
}

/// Opens a short to hold overnight, so `AccruedCash` can be watched with
/// [`test_account_values_raw`]. Close it with [`test_close_paper_short`].
#[tokio::test]
#[ignore]
#[serial]
async fn test_open_paper_short() {
    fill_paper_short_order(Side::Sell, 28).await;
}

/// Closes the short [`test_open_paper_short`] opened.
#[tokio::test]
#[ignore]
#[serial]
async fn test_close_paper_short() {
    fill_paper_short_order(Side::Buy, 29).await;
}

// ============================================================================
// Shortability Tests — Tier 1: Market Data
// ============================================================================

/// The stocks the shortability tests read: `IBKR_SHORTABILITY_SYMBOLS`, or AAPL.
fn shortability_symbols() -> Vec<String> {
    std::env::var("IBKR_SHORTABILITY_SYMBOLS")
        .ok()
        .map(|symbols| {
            symbols
                .split(',')
                .map(str::trim)
                .filter(|symbol| !symbol.is_empty())
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .filter(|symbols| !symbols.is_empty())
        .unwrap_or_else(|| vec!["AAPL".to_owned()])
}

#[tokio::test]
#[ignore]
#[serial]
async fn test_fetch_shortability() {
    init_logging();

    let symbols = shortability_symbols();
    let contracts = symbols
        .iter()
        .map(|symbol| ContractConfig {
            name: symbol.clone(),
            symbol: symbol.clone(),
            security_type: "STK".to_string(),
            exchange: "SMART".to_string(),
            currency: "USD".to_string(),
            last_trade_date: None,
            strike: None,
            right: None,
        })
        .collect();
    let config = test_config(25).with_contracts(contracts);
    let client = connect_client(config).await.expect("connection failed");

    // Every stock is read and printed before any is asserted on, so one run reports them all.
    let mut results = Vec::new();
    for symbol in &symbols {
        let started = Instant::now();
        let result = client
            .fetch_shortability(&InstrumentNameExchange::from(symbol.as_str()))
            .await;
        println!("{symbol}: {result:?} in {:?}", started.elapsed());
        results.push((symbol, result));
    }
    for (symbol, result) in results {
        result.unwrap_or_else(|e| panic!("{symbol}: {e}"));
    }

    let unknown = client.fetch_shortability(&"UNKNOWN_SYMBOL".into()).await;
    assert!(
        matches!(
            unknown,
            Err(ClientError::Api(ApiError::InstrumentInvalid(..)))
        ),
        "{unknown:?}"
    );
}

/// Prints every item IB sends to a streaming generic tick 236 request, with the time since the
/// request, so the ticks' latency and form can be read off. Asserts nothing.
#[test]
#[ignore]
#[serial]
fn test_shortability_raw_ticks() {
    init_logging();

    let window = Duration::from_secs(
        std::env::var("IBKR_PROBE_SECS")
            .ok()
            .and_then(|secs| secs.parse().ok())
            .unwrap_or(30),
    );
    let client = ibapi::client::blocking::Client::connect(
        &format!("127.0.0.1:{}", test_port()),
        test_client_id_base() + 26,
    )
    .expect("connection failed");

    // IBKR_MARKET_DATA_TYPE: 1 live (IB's default), 2 frozen, 3 delayed, 4 delayed frozen. An
    // account without a live subscription gets notice 10089 and no ticks under 1.
    if let Some(data_type) = std::env::var("IBKR_MARKET_DATA_TYPE")
        .ok()
        .and_then(|value| value.parse::<u8>().ok())
    {
        let data_type = match data_type {
            1 => MarketDataType::Realtime,
            2 => MarketDataType::Frozen,
            3 => MarketDataType::Delayed,
            4 => MarketDataType::DelayedFrozen,
            other => panic!("IBKR_MARKET_DATA_TYPE must be 1 to 4, not {other}"),
        };
        println!("market data type: {data_type:?}");
        client
            .switch_market_data_type(data_type)
            .expect("switch_market_data_type failed");
    }

    for symbol in shortability_symbols() {
        let contract = Contract::stock(symbol.as_str()).build();
        let subscription = match client
            .market_data(&contract)
            .generic_ticks([GenericTick::SHORTABLE])
            .subscribe()
        {
            Ok(subscription) => subscription,
            Err(e) => {
                println!("{symbol}: subscribe failed: {e}");
                continue;
            }
        };
        let started = Instant::now();
        loop {
            let remaining = window.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            match subscription.next_timeout(remaining) {
                Some(item) => {
                    println!("{symbol} +{:>6} ms {item:?}", started.elapsed().as_millis())
                }
                None => {
                    println!(
                        "{symbol} +{:>6} ms end of the read",
                        started.elapsed().as_millis()
                    );
                    break;
                }
            }
        }
    }
}

/// The amend of `key`'s working order `id`, now `current` with nothing filled, by `patch`.
fn amend_request<'a>(
    key: &OrderKey<ExchangeId, &'a InstrumentNameExchange>,
    id: &rustrade_execution::order::id::VenueOrderId,
    current: &rustrade_execution::order::amend::AmendTarget,
    patch: rustrade_execution::order::amend::AmendPatch,
) -> rustrade_execution::order::request::OrderRequestAmend<ExchangeId, &'a InstrumentNameExchange> {
    rustrade_execution::order::OrderEvent {
        key: key.clone(),
        state: rustrade_execution::order::amend::RequestAmend::new(
            id.clone(),
            patch,
            current.clone(),
            dec!(0),
        ),
    }
}

/// The algo and its parameters IB lists for the order whose reference is `order_ref`, read by a raw
/// client under its own client id (`all_open_orders` lists every client's orders). An error, not a
/// panic, when it cannot be read, so the test cancels its order before failing.
fn listed_algo(order_ref: String) -> Result<(String, Vec<(String, String)>), String> {
    let config = test_config(42);
    let address = format!("{}:{}", config.host, config.port);
    let raw = ibapi::client::blocking::Client::connect(&address, config.client_id)
        .map_err(|error| format!("raw connection failed: {error}"))?;
    raw.all_open_orders()
        .map_err(|error| format!("all_open_orders failed: {error}"))?
        .timeout_iter_data(Duration::from_secs(10))
        .find_map(|item| match item {
            Ok(ibapi::orders::Orders::OpenOrder(data)) if data.order.order_ref == order_ref => {
                Some((
                    data.order.algo_strategy,
                    data.order
                        .algo_params
                        .into_iter()
                        .map(|param| (param.tag, param.value))
                        .collect(),
                ))
            }
            _ => None,
        })
        .ok_or_else(|| "the order is not listed".to_owned())
}

/// [`listed_algo`] off the runtime, its panic as an error.
async fn read_listed_algo(order_ref: String) -> Result<(String, Vec<(String, String)>), String> {
    tokio::task::spawn_blocking(move || listed_algo(order_ref))
        .await
        .unwrap_or_else(|error| Err(format!("the read panicked: {error}")))
}

/// An order worked by IB's Adaptive algo rests with the algo, and an amend of its price is made:
/// the client sends the algo again with the modify, which IB refuses without it (error 440).
/// Outside regular trading hours too: IB holds the order for the open, far from the market.
/// IB's own listing shows the algo after the placement and after the amend.
#[tokio::test]
#[ignore]
#[serial]
async fn test_amend_an_adaptive_order() {
    use rustrade_execution::order::{
        amend::{AmendPatch, AmendTarget},
        venue_options::{AdaptivePriority, IbAlgo, IbkrOrderOptions},
    };
    const OFFSET: i32 = 41;

    init_logging();
    let aapl = aapl_instrument();
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    let cid = ClientOrderId::new(format!("adaptive-{}", Timestamp::now().as_millisecond()));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: StrategyId::new("test-adaptive"),
        cid: cid.clone(),
    };
    let time_in_force = TimeInForce::GoodUntilEndOfDay;
    println!("Placing Adaptive (Normal) limit order: BUY 1 AAPL @ $1.00 DAY");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                time_in_force,
            )
            .with_venue_options(IbkrOrderOptions::new().with_algo(IbAlgo::Adaptive {
                priority: AdaptivePriority::Normal,
            })),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
        panic!("open failed: {placed:?}");
    };
    let id = open.id.clone();
    let current = AmendTarget {
        side: Side::Buy,
        price: Some(dec!(1.00)),
        quantity: dec!(1),
        kind: OrderKind::Limit,
        time_in_force,
        reduce_only: None,
    };

    tokio::time::sleep(Duration::from_millis(500)).await;
    let adaptive_normal = (
        "Adaptive".to_owned(),
        vec![("adaptivePriority".to_owned(), "Normal".to_owned())],
    );
    let order_ref = cid.0.to_string();
    let placed_algo = read_listed_algo(order_ref).await;
    println!("Amending the price to $1.01");
    let answer = client
        .amend_order(amend_request(
            &key,
            &id,
            &current,
            AmendPatch::default().with_price(dec!(1.01)),
        ))
        .await;
    println!("  answered: {:?}", answer.state);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let order_ref = cid.0.to_string();
    let amended_algo = read_listed_algo(order_ref).await;

    let cancel = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: rustrade_execution::order::request::RequestCancel {
                id: Some(id.clone()),
            },
        })
        .await;
    assert!(cancel.state.is_ok(), "cancel failed: {cancel:?}");

    let made = answer
        .state
        .expect("the amend is made, the algo sent again");
    assert_eq!(made.price, Some(dec!(1.01)));
    assert_eq!(made.kind, OrderKind::Limit);
    assert_eq!(made.open.id, id, "the order keeps its IB order id");
    assert_eq!(
        placed_algo,
        Ok(adaptive_normal.clone()),
        "IB lists the order with the algo"
    );
    assert_eq!(
        amended_algo,
        Ok(adaptive_normal),
        "the amended order keeps the algo"
    );
}

/// Amends a resting limit order's price, then raises its quantity, then changes both, each made in
/// place under the same IB order id; then an amend IB refuses (a price off the tick) leaves it as
/// it was, and an amend of the cancelled order is refused. Outside regular trading hours too: the
/// order rests far from the market.
#[tokio::test]
#[ignore]
#[serial]
async fn test_amend_a_resting_limit_order() {
    use rustrade_execution::order::amend::{AmendPatch, AmendSupport, AmendTarget};
    const OFFSET: i32 = 36;

    init_logging();
    let aapl = aapl_instrument();
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    assert_eq!(client.amend_support(), AmendSupport::ALL);
    let cid = ClientOrderId::new(format!("amend-limit-{}", Timestamp::now().as_millisecond()));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: StrategyId::new("test-amend-limit"),
        cid: cid.clone(),
    };
    let time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };
    println!("Placing limit order: BUY 1 AAPL @ $1.00 GTC");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                time_in_force,
            ),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
        panic!("open failed: {placed:?}");
    };
    let id = open.id.clone();
    let mut current = AmendTarget {
        side: Side::Buy,
        price: Some(dec!(1.00)),
        quantity: dec!(1),
        kind: OrderKind::Limit,
        time_in_force,
        reduce_only: None,
    };

    for (what, patch) in [
        (
            "price to $1.01",
            AmendPatch::default().with_price(dec!(1.01)),
        ),
        (
            "quantity up to 3",
            AmendPatch::default().with_quantity(dec!(3)),
        ),
        (
            "price to $1.02 and quantity down to 2",
            AmendPatch::default()
                .with_price(dec!(1.02))
                .with_quantity(dec!(2)),
        ),
    ] {
        // Spaced, so IB has finished the previous amend: one that reaches IB while it still
        // processes an earlier one waits for IB to validate it (see the back-to-back case below).
        tokio::time::sleep(Duration::from_millis(500)).await;
        println!("Amending {what}");
        let started = Instant::now();
        let answer = client
            .amend_order(amend_request(&key, &id, &current, patch))
            .await;
        println!("  answered in {:?}: {:?}", started.elapsed(), answer.state);
        let made = answer.state.expect("the amend is made");
        let expected = patch.apply(&current, dec!(0)).unwrap();
        assert_eq!(made.price, expected.price, "{what}");
        assert_eq!(made.quantity, expected.quantity, "{what}");
        assert_eq!(made.kind, OrderKind::Limit, "{what}");
        assert_eq!(made.open.id, id, "{what}: the order keeps its IB order id");
        assert_eq!(made.previous_id, None, "{what}");
        current = expected;
    }

    let listed_terms = |orders: &[rustrade_execution::order::Order<
        ExchangeId,
        InstrumentNameExchange,
        rustrade_execution::order::state::Open,
    >]| {
        orders
            .iter()
            .find(|order| order.key.cid == cid)
            .map(|order| (order.price, order.quantity))
    };
    let open_orders = client
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    assert_eq!(
        listed_terms(&open_orders),
        Some((Some(dec!(1.02)), dec!(2))),
        "IB lists the amended terms"
    );

    tokio::time::sleep(Duration::from_millis(500)).await;
    println!("Amending the price to $1.005, off AAPL's $0.01 tick");
    let refused = client
        .amend_order(amend_request(
            &key,
            &id,
            &current,
            AmendPatch::default().with_price(dec!(1.005)),
        ))
        .await;
    println!("  answer: {:?}", refused.state);
    // IB refuses it (201), or, if it holds it unvalidated past the answer's bound, its outcome is
    // unknown; never made.
    assert!(
        refused.state.is_err(),
        "IB never makes the amend: {refused:?}"
    );
    let open_orders = client
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    assert_eq!(
        listed_terms(&open_orders),
        Some((Some(dec!(1.02)), dec!(2))),
        "a refused amend leaves the order as it was"
    );

    // Back to back: the second reaches IB while it still processes the first, and IB can send it
    // back with its terms unvalidated (`PendingSubmit`). Whatever each answer is, what IB lists
    // once it has settled is the last amend answered as made, or the terms before both, or an
    // amend answered unknown after it, which IB may have made later.
    tokio::time::sleep(Duration::from_millis(500)).await;
    println!("Amending twice at once: price to $1.03, then $1.04");
    let mut settled = current.clone();
    let mut possible = vec![settled.price];
    for price in [dec!(1.03), dec!(1.04)] {
        let started = Instant::now();
        let answer = client
            .amend_order(amend_request(
                &key,
                &id,
                &settled,
                AmendPatch::default().with_price(price),
            ))
            .await;
        println!(
            "  ${price} answered in {:?}: {:?}",
            started.elapsed(),
            answer.state
        );
        match answer.state {
            Ok(made) => {
                assert_eq!(made.price, Some(price), "a made amend carries its price");
                settled.price = Some(price);
                possible = vec![settled.price];
            }
            Err(error) if error.is_outcome_unknown() => possible.push(Some(price)),
            Err(_) => {}
        }
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let open_orders = client
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    let listed = listed_terms(&open_orders);
    assert!(
        listed.is_some_and(|(price, quantity)| quantity == dec!(2) && possible.contains(&price)),
        "IB lists the last amend answered as made, or one answered unknown after it: \
         {listed:?}, expected one of {possible:?}"
    );

    let cancel = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: rustrade_execution::order::request::RequestCancel {
                id: Some(id.clone()),
            },
        })
        .await;
    assert!(cancel.state.is_ok(), "cancel failed: {cancel:?}");
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Without an account stream, the client still tracks the order, so the amend reaches IB.
    println!("Amending the cancelled order");
    let after_cancel = client
        .amend_order(amend_request(
            &key,
            &id,
            &current,
            AmendPatch::default().with_price(dec!(1.03)),
        ))
        .await;
    println!("  answer: {:?}", after_cancel.state);
    // IB answers 104, "Can't modify a filled order", for a cancelled order too; its cancelled
    // status can arrive first.
    assert!(
        matches!(
            &after_cancel.state,
            Err(OrderError::Rejected(ApiError::OrderNotLive(reason))) if reason.starts_with("[104]")
        ) || matches!(
            &after_cancel.state,
            Err(OrderError::Rejected(ApiError::OrderAlreadyCancelled))
        ),
        "IB refuses an amend of a cancelled order: {after_cancel:?}"
    );
}

/// Amends a limit order working at the exchange to a buy price far through the market, which IB's
/// price check refuses by cancelling the order: the amend is answered refused with the order ended,
/// or, when IB begins the cancel over a second after its echo, answered made (see
/// `IbkrClient::amend_order`). Either way IB no longer lists the order. Needs the US regular
/// session, where the order is working (`Submitted`) rather than held. If IB made the amend
/// instead, the order would buy 1 AAPL: run the paper account's flat check after.
#[tokio::test]
#[ignore]
#[serial]
async fn test_an_amend_ib_refuses_by_cancelling_the_order_ends_it() {
    use rustrade_execution::order::amend::{AmendPatch, AmendTarget};
    const OFFSET: i32 = 38;

    init_logging();
    let aapl = aapl_instrument();
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    let cid = ClientOrderId::new(format!("amend-far-{}", Timestamp::now().as_millisecond()));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: StrategyId::new("test-amend-far"),
        cid: cid.clone(),
    };
    let time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };
    println!("Placing limit order: BUY 1 AAPL @ $1.00 GTC");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(1.00)),
                dec!(1),
                OrderKind::Limit,
                time_in_force,
            ),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
        panic!("open failed: {placed:?}");
    };
    let id = open.id.clone();
    let current = AmendTarget {
        side: Side::Buy,
        price: Some(dec!(1.00)),
        quantity: dec!(1),
        kind: OrderKind::Limit,
        time_in_force,
        reduce_only: None,
    };
    // Working at the exchange by now.
    tokio::time::sleep(Duration::from_secs(2)).await;

    println!("Amending the price to $2,500, far through the market");
    let sent_at = Timestamp::now();
    let started = Instant::now();
    let answer = client
        .amend_order(amend_request(
            &key,
            &id,
            &current,
            AmendPatch::default().with_price(dec!(2500)),
        ))
        .await;
    let answered_in = started.elapsed();
    println!("  answered in {answered_in:?}: {:?}", answer.state);
    // IB can still be cancelling the order when the amend is answered.
    let mut listed = true;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        listed = client
            .fetch_open_orders(std::slice::from_ref(&aapl))
            .await
            .expect("fetch_open_orders failed")
            .iter()
            .any(|order| order.key.cid == cid);
        if !listed {
            break;
        }
    }
    if listed {
        let _ = client
            .cancel_order(rustrade_execution::order::OrderEvent {
                key: key.clone(),
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(id.clone()),
                },
            })
            .await;
    }
    assert!(!listed, "IB no longer lists the order: {answer:?}");
    match &answer.state {
        Err(OrderError::AmendEndedOrder(_)) => {}
        // IB's cancel came after the second the client waits for one. An answer sooner than that
        // did not wait.
        Ok(amended)
            if amended.price == Some(dec!(2500)) && answered_in >= Duration::from_secs(1) =>
        {
            println!("IB's price check cancelled the order after the amend was answered made");
        }
        _ => panic!("IB's price check ends the order with the amend: {answer:?}"),
    }
    // An order IB filled is unlisted too.
    let trades = client
        .fetch_trades(sent_at, Timestamp::now(), std::slice::from_ref(&aapl))
        .await
        .expect("fetch_trades failed")
        .trades;
    assert!(trades.is_empty(), "the order filled: {trades:?}");
}

/// Amends the limit of a stop-limit order IB holds until its trigger to a price far through the
/// trigger, which IB's price check refuses by cancelling the order, with no 201 for the modify:
/// the amend is answered refused with the order ended, and IB no longer lists it. Needs the US
/// regular session, where IB checks a held stop's limit on a modify.
#[tokio::test]
#[ignore]
#[serial]
async fn test_an_amend_ib_refuses_by_cancelling_a_held_stop_limit_ends_it() {
    use rustrade_execution::order::amend::{AmendPatch, AmendTarget};
    const OFFSET: i32 = 40;

    init_logging();
    let aapl = aapl_instrument();
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    let cid = ClientOrderId::new(format!(
        "amend-far-stop-{}",
        Timestamp::now().as_millisecond()
    ));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: StrategyId::new("test-amend-far-stop"),
        cid: cid.clone(),
    };
    let kind = OrderKind::StopLimit {
        trigger_price: dec!(600),
    };
    let time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };
    println!("Placing stop-limit order: BUY 1 AAPL, stop $600, limit $600, GTC");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(Side::Buy, Some(dec!(600)), dec!(1), kind, time_in_force),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
        panic!("open failed: {placed:?}");
    };
    let id = open.id.clone();
    let current = AmendTarget {
        side: Side::Buy,
        price: Some(dec!(600)),
        quantity: dec!(1),
        kind,
        time_in_force,
        reduce_only: None,
    };
    tokio::time::sleep(Duration::from_secs(2)).await;

    println!("Amending the limit to $2,500, far through the stop");
    let started = Instant::now();
    let answer = client
        .amend_order(amend_request(
            &key,
            &id,
            &current,
            AmendPatch::default().with_price(dec!(2500)),
        ))
        .await;
    println!("  answered in {:?}: {:?}", started.elapsed(), answer.state);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let open_orders = client
        .fetch_open_orders(std::slice::from_ref(&aapl))
        .await
        .expect("fetch_open_orders failed");
    let listed = open_orders.iter().any(|order| order.key.cid == cid);
    if listed {
        let _ = client
            .cancel_order(rustrade_execution::order::OrderEvent {
                key: key.clone(),
                state: rustrade_execution::order::request::RequestCancel {
                    id: Some(id.clone()),
                },
            })
            .await;
    }
    assert!(
        matches!(answer.state, Err(OrderError::AmendEndedOrder(_))),
        "IB's price check ends the held stop with the amend: {answer:?}"
    );
    assert!(!listed, "IB no longer lists the order");
}

/// Amends a resting stop-limit order's trigger and limit together.
#[tokio::test]
#[ignore]
#[serial]
async fn test_amend_a_resting_stop_limit_order() {
    use rustrade_execution::order::amend::{AmendPatch, AmendTarget};
    const OFFSET: i32 = 37;

    init_logging();
    let aapl = aapl_instrument();
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    let cid = ClientOrderId::new(format!(
        "amend-stop-limit-{}",
        Timestamp::now().as_millisecond()
    ));
    let key = OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: StrategyId::new("test-amend-stop-limit"),
        cid,
    };
    let kind = OrderKind::StopLimit {
        trigger_price: dec!(0.01),
    };
    println!("Placing stop-limit order: SELL 1 AAPL, stop $0.01, limit $0.01, DAY");
    let placed = client
        .open_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: RequestOpen::new(
                Side::Sell,
                Some(dec!(0.01)),
                dec!(1),
                kind,
                TimeInForce::GoodUntilEndOfDay,
            ),
        })
        .await;
    let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
        panic!("open failed: {placed:?}");
    };
    let id = open.id.clone();
    let current = AmendTarget {
        side: Side::Sell,
        price: Some(dec!(0.01)),
        quantity: dec!(1),
        kind,
        time_in_force: TimeInForce::GoodUntilEndOfDay,
        reduce_only: None,
    };

    println!("Amending the stop to $0.02 and the limit to $0.02");
    let answer = client
        .amend_order(amend_request(
            &key,
            &id,
            &current,
            AmendPatch::default()
                .with_trigger_price(dec!(0.02))
                .with_price(dec!(0.02)),
        ))
        .await;
    println!("  answer: {:?}", answer.state);
    let made = answer.state.expect("the amend is made");
    assert_eq!(
        made.kind,
        OrderKind::StopLimit {
            trigger_price: dec!(0.02)
        }
    );
    assert_eq!(made.price, Some(dec!(0.02)));
    assert_eq!(made.open.id, id);

    let cancel = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key.clone(),
            state: rustrade_execution::order::request::RequestCancel { id: Some(id) },
        })
        .await;
    assert!(cancel.state.is_ok(), "cancel failed: {cancel:?}");
}

/// Reads on the account stream why each of two orders ended: IB's own cause for a cancel its price
/// check made (an amend far through the market), and `Requested` for a cancel this client asked
/// for. Needs the US regular session, where the orders are working (`Submitted`) rather than held.
/// If IB made the amend instead, the order would buy 1 AAPL: run the paper account's flat check
/// after.
#[tokio::test]
#[ignore]
#[serial]
async fn test_the_account_stream_says_why_an_order_was_cancelled() {
    use rustrade_execution::order::{
        amend::{AmendPatch, AmendTarget},
        request::RequestCancel,
        state::{EndReason, InactiveOrderState},
    };
    const OFFSET: i32 = 39;

    init_logging();
    let aapl = aapl_instrument();
    let client = connect_client(resolved_aapl_config(OFFSET))
        .await
        .expect("connection failed");
    let mut stream = client
        .account_stream(&[], &[])
        .await
        .expect("account_stream failed");
    let stamp = Timestamp::now().as_millisecond();
    let time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };
    let key_of = |cid: &ClientOrderId| OrderKey {
        exchange: ExchangeId::Ibkr,
        instrument: &aapl,
        strategy: StrategyId::new("test-end-reason"),
        cid: cid.clone(),
    };
    let refused = ClientOrderId::new(format!("end-reason-refused-{stamp}"));
    let asked = ClientOrderId::new(format!("end-reason-asked-{stamp}"));
    // Leave nothing working, whatever happened: run before any assertion or panic.
    let cancel_listed = async || {
        let open_orders = client
            .fetch_open_orders(std::slice::from_ref(&aapl))
            .await
            .expect("fetch_open_orders failed");
        for order in open_orders
            .iter()
            .filter(|order| order.key.cid == refused || order.key.cid == asked)
        {
            let _ = client
                .cancel_order(rustrade_execution::order::OrderEvent {
                    key: key_of(&order.key.cid),
                    state: RequestCancel { id: None },
                })
                .await;
        }
    };
    let mut ids = Vec::new();
    for cid in [&refused, &asked] {
        println!("Placing limit order {cid}: BUY 1 AAPL @ $1.00 GTC");
        let placed = client
            .open_order(rustrade_execution::order::OrderEvent {
                key: key_of(cid),
                state: RequestOpen::new(
                    Side::Buy,
                    Some(dec!(1.00)),
                    dec!(1),
                    OrderKind::Limit,
                    time_in_force,
                ),
            })
            .await;
        let OrderState::Active(ActiveOrderState::Open(open)) = &placed.state else {
            cancel_listed().await;
            panic!("open of {cid} failed: {placed:?}");
        };
        ids.push(open.id.clone());
    }
    // Working at the exchange by now.
    tokio::time::sleep(Duration::from_secs(2)).await;

    println!("Amending {refused} to $2,500, far through the market; cancelling {asked}");
    let current = AmendTarget {
        side: Side::Buy,
        price: Some(dec!(1.00)),
        quantity: dec!(1),
        kind: OrderKind::Limit,
        time_in_force,
        reduce_only: None,
    };
    let amended = client
        .amend_order(amend_request(
            &key_of(&refused),
            &ids[0],
            &current,
            AmendPatch::default().with_price(dec!(2500)),
        ))
        .await;
    println!("  amend answered {:?}", amended.state);
    let cancelled = client
        .cancel_order(rustrade_execution::order::OrderEvent {
            key: key_of(&asked),
            state: RequestCancel {
                id: Some(ids[1].clone()),
            },
        })
        .await;
    println!("  cancel answered {:?}", cancelled.state);

    // The end of each order as the stream reports it: `Some(reason)` once it ended.
    let mut ends: std::collections::HashMap<ClientOrderId, Option<EndReason>> = Default::default();
    let _ = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(event) = stream.next().await {
            if let AccountEventKind::OrderSnapshot(snapshot) = &event.kind {
                let report = snapshot.value();
                let cid = &report.order.key.cid;
                if (cid == &refused || cid == &asked)
                    && let OrderState::Inactive(state) = &report.order.state
                {
                    println!("  {cid} ended: {state:?}");
                    if matches!(
                        state,
                        InactiveOrderState::Cancelled(_) | InactiveOrderState::Expired(_)
                    ) {
                        ends.insert(cid.clone(), state.end_reason().cloned());
                    }
                }
            }
            if ends.len() == 2 {
                return;
            }
        }
    })
    .await;

    cancel_listed().await;

    assert_eq!(
        ends.get(&asked),
        Some(&Some(EndReason::Requested)),
        "a cancel this client asked for reads Requested: {ends:?}"
    );
    let Some(Some(EndReason::Other(text))) = ends.get(&refused) else {
        panic!("IB's price-check cancel carries IB's reason: {ends:?}");
    };
    assert!(
        text.to_lowercase().contains("price") && !text.contains('<'),
        "IB's reason, without HTML: {text}"
    );
}
