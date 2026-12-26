//! Interactive Brokers ExecutionClient implementation.
//!
//! Uses the `ibapi` crate for IB TWS/Gateway connectivity. Supports equities,
//! futures, options, and forex.
//!
//! # Testing Status
//!
//! **NOT TESTED in CI.** IBKR has not confirmed permission to use credentials
//! for CI, and requires IB Gateway/TWS running locally.
//!
//! **Tested locally:** All execution tests (connection, orders, account streaming)
//! run on paper trading accounts — no market data subscriptions required, except for
//! [shortability](#shortability).
//!
//! # Connection
//!
//! Requires TWS or IB Gateway running locally with API enabled:
//!
//! | Application | Live Port | Paper Port |
//! |-------------|-----------|------------|
//! | TWS         | 7496      | 7497       |
//! | IB Gateway  | 4001      | 4002       |
//!
//! Enable API in TWS/Gateway: Configure → API → Settings → Enable ActiveX and Socket Clients.
//! For order placement, uncheck "Read-Only API".
//!
//! # Architecture
//!
//! - Connection: TCP socket to TWS/Gateway
//! - Orders: Subscription-based events (OrderStatus, ExecutionData, CommissionAndFeesReport)
//! - Account: Balances and positions, read on request
//!
//! # Balances and carrying costs
//!
//! Balances are read from IB's values for each account the login manages, one per currency in IB's
//! ledger, named by the currency's code, and summed per currency over the accounts. A login that
//! manages several accounts, such as an advisor's, has not been tested.
//! [`ExecutionClient::account_stream`] delivers no balances.
//!
//! - `total` is the currency's `TotalCashBalance` (else `CashBalance`): its cash, negative while
//!   the account borrows it. It is not converted into the base currency.
//! - `accrued` ([`Balance::accrued`](crate::balance::Balance::accrued)) is the currency's
//!   `AccruedCash`: interest accrued this month and not yet posted, positive when the account
//!   earns it.
//! - `free` is `total`, capped at the account's `AvailableFunds` converted into the currency at
//!   IB's ledger rate. IB reports `AvailableFunds` only for the whole account, so every currency
//!   is capped by the same funds and the `free` values do not add up. It is negative when `total`
//!   is. With several accounts, each is capped by its own funds before they are summed. Without a
//!   rate to convert the funds, `free` is `total`, logged at WARN.
//!
//! The ledger's `BASE` row, every currency converted into the base currency and summed, is not
//! returned.
//!
//! As IB documents it, interest accrues daily through the month in `AccruedCash` and is posted to
//! cash at the month's end or in the first days of the next. Until then `total` leaves it out, so
//! the cash the account will hold is `total + accrued`. Stock borrow fees accrue daily too; IB
//! does not document whether they accrue in `AccruedCash` or when they post. On a paper account,
//! a short stock position's borrow fee, charged for every calendar day from settlement, accrued in
//! the `AccruedCash` of the stock's currency, was booked several days late, and posted to that
//! currency's cash early in the next month as the month's "Net Short Stock Interest". So there,
//! until it posted, `total` left it out and `total + accrued` included it; a live account may
//! differ. For a short held from 12 October to 6 November 2026, in US Eastern dates:
//!
//! - The fees for 13–15 October first appeared on 16 October.
//! - October's total posted to cash on 4 November, the third business day, as IB support had
//!   said.
//! - No fee for November had appeared when the position was closed at the open on 6 November. The
//!   first part appeared by early 7 November, so a fee can still arrive after the position that
//!   incurred it is gone.
//!
//! Fills carry none of these charges, so PnL computed from them excludes them too.
//!
//! # Fill fees
//!
//! A fill's [`Trade::fees`](crate::trade::Trade::fees) is the `commission_and_fees` of the
//! `CommissionAndFeesReport` IB sends for its execution, in that report's currency, unchanged. That
//! figure includes the regulatory fees IB passes through and any tax IB charges on the commission
//! itself, such as GST. Taxes IB bills separately from commissions, such as stamp duty or a
//! financial transaction tax, are not known to be included, so on markets that levy them `fees`
//! may understate what a fill cost. A commission that is not a finite number, or is too large
//! for a `Decimal`, becomes a zero fee, logged at WARN; IB should never send one for a real fill.
//! An execution whose report IB did not send has a zero fee in
//! [`UNKNOWN_FEE_ASSET`](execution::UNKNOWN_FEE_ASSET).
//!
//! # Shortability
//!
//! [`ShortabilityClient`](crate::client::ShortabilityClient) reads what IB says about lending a
//! stock from its shortable market data ticks, so unlike the rest of this client it uses one of
//! the account's market data lines while it runs. It asks for IB's delayed data, which IB serves
//! only where the account has no live subscription, so an account without one still gets an
//! answer. See `fetch_shortability` under [`IbkrClient`]'s trait implementations, and
//! [`IbkrConfig::shortability_timeout`].
//!
//! # Limitations
//!
//! - **Order types**: Market, Limit, Stop, StopLimit, TrailingStop, TrailingStopLimit,
//!   and Bracket (entry + take-profit + stop-loss) supported. The client refuses any other kind,
//!   a trailing stop with an activation price, and a `BasisPoints` trailing offset unsent with
//!   [`OrderError::UnsupportedOrderType`]
//! - **IB algos**: an order can be worked by IB's Adaptive algo, set with
//!   [`RequestOpen::venue_options`](crate::order::request::RequestOpen::venue_options) and
//!   [`IbkrOrderOptions`](crate::order::venue_options::IbkrOrderOptions). The client keeps the
//!   algo with its record of the order and sends it again with every amend, since IB refuses a
//!   modify that leaves it out (error 440); an order adopted from IB's listing keeps the algo IB
//!   lists, one this client does not model included. The client refuses an algo on a combo
//!   unsent, and leaves the order's type and time in force to IB, which has worked Adaptive
//!   stop-limit and good-till-cancelled orders beyond the limit and market day orders it
//!   documents; IB refuses one on an order routed to a named exchange and on products it does not
//!   cover, and holds one sent outside regular trading hours until the session opens. Brackets
//!   take no algo
//! - **TimeInForce**: No `post_only` (IB has no maker-only orders), and `AtClose` only on a
//!   market or limit order (sent as market- or limit-on-close); a bracket takes none of
//!   `AtClose`, `ImmediateOrCancel` or `FillOrKill` (its exits share the time in force). The client
//!   refuses these unsent with [`OrderError::UnsupportedTimeInForce`]; IB decides the rest
//! - **Client order ids** travel as each order's IB order reference, so they are at most 128
//!   ASCII characters
//! - **Amends** go through IB's modify, under the order's IB order id: price, total quantity
//!   and trigger price, but not a trailing stop's (see
//!   [`amend_order`](IbkrClient#method.amend_order)). An order modified outside this client, such
//!   as by hand in TWS, is reported with its new terms once IB sends them on the account stream
//!   (see [Order terms](IbkrClient#order-terms) on [`ExecutionClient::account_stream`], and
//!   [`OrderContext`]).
//!
//! # Reconnection & Recovery
//!
//! `ibapi` reconnects its socket to TWS/Gateway by itself, with the same client ID.
//! In-flight requests fail with `ConnectionReset` at the drop, and new sends are refused
//! with `Reconnecting` until the reconnect completes. An open refused that way was not sent,
//! so it fails with [`OrderError::NotPlaced`]; an open cut off by the drop may have reached
//! TWS, so it fails with a transient [`OrderError::Connectivity`], whose outcome is unknown, as
//! does a cancel or amend either way. The account reads fail with a transient
//! [`ConnectivityError`] (see [Account read errors](#account-read-errors)). If the reconnect
//! fails, `ibapi` shuts the client down. A send failing then, or after the client was shut down
//! (`ConnectionFailed`, `Shutdown`), may still have reached TWS, since a closed socket fails a
//! pending write with `Shutdown`: it fails with [`OrderError::Connectivity`] carrying
//! [`ConnectivityError::Closed`], whose outcome is unknown and which is not transient. So does
//! an amend whose answer is cut off so. A send refused unwritten after the shutdown reports the
//! same, because ibapi answers both with the same error.
//!
//! [`ExecutionClient::account_stream`] stays open across a successful reconnect. It
//! detects the gap and, once delivery is restored, recovers the fills TWS sent while
//! the socket was down, emitting each exactly once: as a `Trade`, or as a
//! `TradeAmended` when it corrects an earlier execution. It then reports how each order
//! it held as live ended during the gap, if it did. The same applies when TWS loses its
//! own link to IB's servers (notice 1100) and later restores it (1101/1102). See that
//! method for the details.
//!
//! Each order carries its client order id as its IB order reference, which IB lists with
//! the order, its executions and its completion. So a client finds its orders by the id
//! they were placed with even across a restart: [`ExecutionClient::account_snapshot`] and
//! [`ExecutionClient::fetch_open_orders`] list them under it and track them again, and
//! [`OrderStatusClient`] finds how they ended.
//!
//! Fills of orders that other API clients or TWS placed on the account are reported only when
//! [`IbkrConfig::other_clients_fills`] is set, as trades of origin
//! [`External`](crate::trade::TradeOrigin::External). A fill IB flags as an IB-initiated
//! liquidation is reported either way, as a
//! [`Liquidation`](crate::trade::TradeOrigin::Liquidation), on the stream, by fill recovery and by
//! `fetch_trades`, whenever IB sends it to this connection. The stream reports one as it happens
//! only when IB tags its execution with this client's ID: `ibapi` drops a live execution tagged
//! with another client's, so such a fill reaches only fill recovery and `fetch_trades`. Which ID
//! IB gives a liquidation's execution is not documented.
//!
//! # Account read errors
//!
//! The account reads ([`ExecutionClient::account_snapshot`], [`ExecutionClient::fetch_balances`],
//! [`ExecutionClient::fetch_open_orders`], [`ExecutionClient::fetch_trades`] and
//! [`OrderStatusClient::fetch_ended_orders`]) fail with:
//!
//! - [`ConnectivityError::Socket`] when the connection drops during the read, or `ibapi` refuses
//!   the request while it reconnects. Transient: retry once `ibapi` has reconnected.
//! - [`ConnectivityError::Timeout`] when IB sends nothing for 10 seconds before the end of a
//!   listing, or does not answer the request for the login's accounts within 30 seconds.
//!   Transient: retry.
//! - [`UnindexedClientError::Internal`] for any other failure, among them a client `ibapi` has
//!   given up reconnecting or one that has shut down. Retrying cannot help: replace the client
//!   (see [Caller Responsibilities](#caller-responsibilities)). Each method names its other cases.
//!
//! `account_snapshot`, `fetch_open_orders` and `fetch_trades` also refuse, with
//! [`ApiError::InstrumentInvalid`], the first of the requested `instruments` they cannot match to
//! what IB reports: one not in the client's [`ContractRegistry`] under that exact name, case
//! included. IB reports fills, orders and positions by contract ID, and the registry maps an ID
//! back only to the name it was registered under, so such a read could find nothing about the
//! instrument. The check comes first, so the refusal is returned even while the connection is
//! down, and nothing is sent to IB. Retrying cannot help: register the contract with
//! [`IbkrClient::register_contract`], or correct the name. A name registered again with another
//! contract while the read runs can still miss what IB reports under its earlier contract ID.
//!
//! A read that fails returns nothing of what it read: part of a listing is not mistaken for all
//! of it.
//!
//! `account_snapshot` and `fetch_balances` send their request for the login's accounts only while
//! the client is connected, so they fail at once while the connection is down. When the connection
//! drops between that check and the request, `ibapi` holds the request while it reconnects, for at
//! most the 30 seconds it gives that request: the read then fails with
//! [`ConnectivityError::Timeout`] if the reconnect has not ended by then.
//!
//! # Caller Responsibilities
//!
//! 1. **Fill reconciliation**: when fill recovery fails repeatedly, the stream reports the
//!    gap as `AccountEventKind::FillRecoveryGaveUp` and stays open. Read the gap's fills
//!    with [`ExecutionClient::fetch_trades`]. A `VenueRetention` gap is the part IB no longer
//!    holds: `fetch_trades` cannot read it, so reconcile it from another source.
//! 2. **Permanent disconnect**: when `ibapi` gives up reconnecting,
//!    [`IbkrClient::disconnect`] is called, or TWS/Gateway ends the API session,
//!    `account_stream` ends with `StreamTerminated`, and `account_stream` on the
//!    shut-down client fails, so replace the client, by reconnecting with
//!    [`IbkrClient::connect_sync`] and choosing the client ID: the caller's decision. The old
//!    client's connection is closed in each case, so TWS/Gateway frees its ID once it has
//!    processed the close (see [`IbkrClient::disconnect`]); until then a connect with the same
//!    ID fails with [`IbkrConnectError::ClientIdInUse`]. A new `IbkrClient` tracks the
//!    orders the old one placed once an account snapshot or `fetch_open_orders` lists them;
//!    until then their events are dropped.
//! 3. **Stale state cleanup**: Periodically call [`IbkrClient::clear_stale_executions`],
//!    [`IbkrClient::clear_stale_order_ids`], and [`IbkrClient::clear_stale_pending_cancels`]
//!
//! **Rationale**: IBKR uses TCP to local TWS/Gateway, not cloud WebSocket. `ibapi`
//! owns the transient reconnect. Replacing a client that is gone for good requires IB
//! Gateway availability and client ID coordination, decisions that belong in the
//! caller's wrapper, not the library.
//!
//! # See Also
//!
//! - [IB API Documentation](https://www.interactivebrokers.com/campus/ibkr-api-page/trader-workstation-api/)
//! - `rustrade_data::exchange::ibkr` for market data

pub mod account;
mod amend;
mod clock;
mod connect;
pub mod contract;
mod ended_orders;
pub mod execution;
#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
mod fake_gateway_tests;
pub mod order;
mod order_reads;
mod recovery;
mod shortability;

use crate::{
    AccountEventKind, AccountSnapshot, InstrumentAccountSnapshot, Snapshot, UnindexedAccountEvent,
    UnindexedAccountSnapshot,
    balance::{AssetBalance, is_requested},
    client::{
        BracketOrderClient, ClientInstrument, ExecutionClient, OrderStatusClient, VenueOrderStatus,
        dedup::new_dedup_cache,
        order_recovery::{KnownLiveOrders, SharedKnownLiveOrders},
    },
    error::{
        ApiError, ConnectivityError, NotPlacedReason, OrderError, StreamTerminationReason,
        UnindexedClientError, UnindexedOrderError,
    },
    order::{
        Order, OrderEvent, OrderKey, OrderKind, TimeInForce, UnindexedOrderSnapshot,
        amend::{AmendSupport, Amended},
        bracket::{
            BracketOrderRequest as UnifiedBracketOrderRequest,
            BracketOrderResult as UnifiedBracketOrderResult,
        },
        id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
        report::{OrderReport, ReportedTerms, UnindexedOrderReport},
        request::{
            OrderRequestAmend, OrderRequestCancel, OrderRequestOpen, OrderResponseCancel,
            UnindexedOrderResponseAmend, UnindexedOrderResponseCancel,
        },
        state::{
            Cancelled, EndReason, Expired, Filled, InactiveOrderState, Open, OrderState,
            UnindexedOrderState,
        },
    },
    position::PositionReport,
    trade::{Trade, TradeOrigin, TradesRead},
};
use account::{BalanceAggregator, PositionAggregator};
use amend::{AmendAnswer, AmendReader, IBKR_AMEND};
use clock::OrderClock;
pub use connect::{ConnectOutcome, ContractSkipReason, IbkrConnectError, SkippedContract};
use contract::ResolveContractError;
use execution::{
    ExecutionBuffer, ExecutionRevision, ExecutionScope, ResolvedExecution, parse_decimal_or_warn,
    try_decimal_or_warn,
};
use futures::stream::BoxStream;
use ibapi::{
    accounts::{AccountId, AccountMultiValue, AccountUpdateMulti, LedgerOnly},
    client::blocking::Client,
};
use jiff::{SignedDuration, Timestamp, tz::TimeZone};
use order::IbAlgoFields;
pub use order::{BracketOrderRequest, BracketOrderResult};
use order::{
    OrderContext, OrderIdMap, OrderMappingError, PendingCancels, build_ib_bracket_with_oca,
    side_to_action, time_in_force_to_ib,
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    ibkr::{ContractRegistry, ContractRegistryError},
    instrument::{kind::InstrumentKindDiscriminant, name::InstrumentNameExchange},
};
use rustrade_integration::protocol::network::{NetworkOptions, UnsupportedNetworkOption};
use serde::{Deserialize, Serialize};
pub use shortability::DEFAULT_SHORTABILITY_TIMEOUT;
use smol_str::format_smolstr;
use std::{
    collections::HashSet,
    ops::ControlFlow,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};
use thiserror::Error;
use tokio::sync::mpsc;
use tracing::{debug, error, info, trace, warn};

/// Configuration for the IBKR execution client.
///
/// `#[non_exhaustive]`, so a setting can be added without breaking a caller. Build one with
/// [`IbkrConfig::new`] and the `with_*` methods, or deserialise one: every setting `new` does not
/// take has a serde default.
#[non_exhaustive]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrConfig {
    /// TWS/Gateway host (e.g., "127.0.0.1")
    pub host: String,
    /// TWS/Gateway port (7496=TWS live, 7497=TWS paper, 4001=GW live, 4002=GW paper)
    pub port: u16,
    /// Client ID (must be unique per connection)
    pub client_id: i32,
    /// Account ID (e.g., "DU123456" for paper).
    ///
    /// Currently unused: balances and positions are read for every account the login manages.
    /// Reserved for future multi-account routing (advisor accounts).
    pub account: String,
    /// Contracts to resolve and register on connect. [`IbkrClient::connect_sync`] fails if any
    /// of them cannot be registered; [`IbkrClient::connect_sync_lenient`] connects without it
    /// and reports it.
    #[serde(default)]
    pub contracts: Vec<ContractConfig>,
    /// Also report fills of orders that other API clients, or TWS itself, placed on the account,
    /// as trades of origin [`External`](crate::trade::TradeOrigin::External). Off by default.
    ///
    /// Off, this client reports its own orders' fills only. Leave it off when several API clients
    /// each feed an engine from one account: each would otherwise apply the others' fills too.
    ///
    /// On, another client's execution is reported wherever this client reads it. Fill recovery
    /// and [`fetch_trades`](ExecutionClient::fetch_trades) ask IB for every client's executions,
    /// and IB answers with them. IB does not send another API client's execution to a connection
    /// live, client id 0 included, so the account stream reports one only when its recovery reads
    /// it after a disconnect: read the rest with `fetch_trades`. IB numbers orders per API
    /// client, so such a trade's
    /// [`order_id`](crate::trade::Trade::order_id) is IB's permanent id for the order (`perm:`
    /// and the id) rather than the client's order id, which could name one of this client's.
    ///
    /// A fill of an order this client's id placed is its own, even when the client does not
    /// track the order, such as one placed before a restart. IB reports orders entered in TWS
    /// under API client id 0, so a client connected as 0 takes their fills for its own too, under
    /// their IB order id as [`fetch_open_orders`](ExecutionClient::fetch_open_orders) lists the
    /// orders, and reports them as [`Order`](crate::trade::TradeOrigin::Order) whatever this is
    /// set to. To keep manual trading apart from this client's, connect under a non-zero id.
    ///
    /// Either way, a fill IB flags as an IB-initiated liquidation is reported, as
    /// [`Liquidation`](crate::trade::TradeOrigin::Liquidation), since it moves the account's
    /// position whoever placed the order. The account stream reports one live only under this
    /// client's ID (see [the module docs](crate::client::ibkr)).
    #[serde(default)]
    pub other_clients_fills: bool,
    /// How long [`fetch_shortability`](crate::client::ShortabilityClient::fetch_shortability)
    /// waits for IB's shortability ticks before answering with what has arrived, or failing when
    /// nothing has. [`DEFAULT_SHORTABILITY_TIMEOUT`] by default.
    ///
    /// The request holds one of the account's market data lines for up to this long. Zero ends
    /// every request before a tick can arrive, so each one fails with a timeout.
    /// Serialised as whole milliseconds, under `shortability_timeout_ms`.
    #[serde(
        rename = "shortability_timeout_ms",
        default = "default_shortability_timeout",
        with = "crate::client::duration_millis"
    )]
    pub shortability_timeout: std::time::Duration,
    /// How the connection to TWS/Gateway is made ([`with_network`](Self::with_network)). Not
    /// serialised: a deserialised config sets no network option.
    #[serde(skip)]
    network: NetworkOptions,
}

/// `#[serde(default = "…")]` takes a function, not a constant.
fn default_shortability_timeout() -> std::time::Duration {
    DEFAULT_SHORTABILITY_TIMEOUT
}

impl IbkrConfig {
    /// A config connecting to TWS or Gateway at `host`:`port` as API client `client_id`, with no
    /// contracts to register, only this client's fills reported, and the default
    /// [`shortability_timeout`](Self::shortability_timeout).
    pub fn new(
        host: impl Into<String>,
        port: u16,
        client_id: i32,
        account: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            client_id,
            account: account.into(),
            contracts: Vec::new(),
            other_clients_fills: false,
            shortability_timeout: DEFAULT_SHORTABILITY_TIMEOUT,
            network: NetworkOptions::default(),
        }
    }

    /// This config with [`contracts`](Self::contracts) to register on connect.
    #[must_use]
    pub fn with_contracts(self, contracts: Vec<ContractConfig>) -> Self {
        Self { contracts, ..self }
    }

    /// This config with [`other_clients_fills`](Self::other_clients_fills) set.
    #[must_use]
    pub fn with_other_clients_fills(self, other_clients_fills: bool) -> Self {
        Self {
            other_clients_fills,
            ..self
        }
    }

    /// This config with [`shortability_timeout`](Self::shortability_timeout) set.
    #[must_use]
    pub fn with_shortability_timeout(self, shortability_timeout: std::time::Duration) -> Self {
        Self {
            shortability_timeout,
            ..self
        }
    }

    /// This config with the network options of the connection to TWS/Gateway set.
    ///
    /// - **Local address**: the connection is made from it, for a Gateway that accepts API clients
    ///   only from listed addresses; see [`NetworkOptions::with_local_address`] for the address
    ///   family rule. It applies to every connection the client makes, a reconnect after a drop
    ///   included. The host's addresses are tried one after another, not raced.
    /// - **Connect timeout**: bounds the TCP connects, in place of the operating system's own
    ///   limit; it is divided between the host's addresses of the local address's family. It does
    ///   not bound the IB API handshake that follows, or resolving the host. Set a connect
    ///   timeout: without one, each connect, a reconnect's too, waits as long as the operating
    ///   system allows, and a reconnect stuck connecting holds up `ibapi`'s
    ///   [`disconnect`](ibapi::client::blocking::Client::disconnect).
    ///
    /// TLS is refused: the connection to TWS/Gateway is plain TCP. With neither option set,
    /// `ibapi` opens the connection itself, as it always has.
    ///
    /// The options are not serialised: a deserialised config sets none, so call this after
    /// deserialising.
    ///
    /// # Errors
    /// [`UnsupportedNetworkOption`] naming the first option set that this connection cannot
    /// apply: [`Tls`](rustrade_integration::protocol::network::NetworkOption::Tls).
    pub fn with_network(
        mut self,
        network: NetworkOptions,
    ) -> Result<Self, UnsupportedNetworkOption> {
        network.ensure_supported(&connect::NETWORK_OPTIONS, "IBKR TWS/Gateway connection")?;
        self.network = network;
        Ok(self)
    }

    /// The network options of the connection to TWS/Gateway ([`with_network`](Self::with_network)).
    pub fn network(&self) -> &NetworkOptions {
        &self.network
    }
}

/// Pre-configured contract for startup registration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContractConfig {
    pub name: String,
    pub symbol: String,
    pub security_type: String,
    pub exchange: String,
    pub currency: String,
    #[serde(default)]
    pub last_trade_date: Option<String>,
    /// Strike price for options. Uses f64 because `ibapi::Contract.strike` is f64.
    #[serde(default)]
    pub strike: Option<f64>,
    #[serde(default)]
    pub right: Option<String>,
}

impl ContractConfig {
    /// Convert this config into an [`ibapi::contracts::Contract`].
    ///
    /// # Errors
    ///
    /// Returns a [`ContractConfigError`](contract::ContractConfigError) instead of
    /// silently fabricating a wrong contract when the config is incomplete or
    /// unsupported:
    /// - [`UnrecognizedSecurityType`](contract::ContractConfigError::UnrecognizedSecurityType)
    ///   — `security_type` is not one of `STK`/`FUT`/`OPT`/`CASH`.
    /// - [`MissingLastTradeDate`](contract::ContractConfigError::MissingLastTradeDate)
    ///   — `last_trade_date` is absent on a `FUT` or `OPT` contract.
    /// - [`MissingStrike`](contract::ContractConfigError::MissingStrike) — `strike`
    ///   is absent on an `OPT` contract.
    /// - [`MissingOptionRight`](contract::ContractConfigError::MissingOptionRight) —
    ///   `right` is absent on an `OPT` contract.
    /// - [`UnrecognizedOptionRight`](contract::ContractConfigError::UnrecognizedOptionRight)
    ///   — `right` is present but not one of `C`/`CALL`/`P`/`PUT` (case-insensitive).
    ///
    /// A security type added here must also be added to `security_types_of`, or every entry naming
    /// it fails `validate_config`. Nothing enforces that: add the type to
    /// `security_types_cover_every_type_to_contract_builds` too.
    fn to_contract(&self) -> Result<ibapi::contracts::Contract, contract::ContractConfigError> {
        use contract::ContractConfigError as E;
        Ok(match self.security_type.as_str() {
            "STK" => contract::stock_contract(&self.symbol, &self.exchange, &self.currency),
            "FUT" => contract::futures_contract(
                &self.symbol,
                self.last_trade_date
                    .as_deref()
                    .ok_or(E::MissingLastTradeDate)?,
                &self.exchange,
                &self.currency,
            ),
            "OPT" => contract::option_contract(
                &self.symbol,
                self.last_trade_date
                    .as_deref()
                    .ok_or(E::MissingLastTradeDate)?,
                self.strike.ok_or(E::MissingStrike)?,
                self.right.as_deref().ok_or(E::MissingOptionRight)?,
                &self.exchange,
                &self.currency,
            )?,
            "CASH" => contract::forex_contract(&self.symbol, &self.currency),
            other => {
                return Err(E::UnrecognizedSecurityType {
                    security_type: other.to_string(),
                });
            }
        })
    }
}

/// The `ContractConfig::security_type`s that describe an instrument of `kind`: the inverse of the
/// mapping `SUPPORTED_KINDS` states. Empty for a kind this client cannot trade, which
/// `SUPPORTED_KINDS` rejects before any config is checked.
fn security_types_of(kind: InstrumentKindDiscriminant) -> &'static [&'static str] {
    match kind {
        InstrumentKindDiscriminant::Spot => &["STK", "CASH"],
        InstrumentKindDiscriminant::Future => &["FUT"],
        InstrumentKindDiscriminant::Option => &["OPT"],
        InstrumentKindDiscriminant::Perpetual | InstrumentKindDiscriminant::Cfd => &[],
    }
}

/// How long `account_snapshot` waits for IB's next report of an account's positions before
/// giving up on that account's listing.
///
/// Each account's read ends at IB's end-of-listing marker. This only bounds a stall before it.
const POSITION_STALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Maximum time to await an initial `OrderStatus` on an order-placement
/// subscription before giving up. Bounds the placement loops so a silent TWS
/// (e.g. a half-open socket) cannot hang them indefinitely. A timeout yields
/// [`PlacementOutcome::NoStatus`]; the order may still have been submitted, so
/// callers resolve the final state via the order-update/account stream.
const PLACEMENT_STATUS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// IBKR "Order Message" codes that are informational rather than rejections.
///
/// ibapi classifies the `200..=399` range as order rejections
/// (`ORDER_REJECTION_CODE_RANGE`) — bar 202 and, since 4.1.0, 317, both of
/// which are resolved ahead of the range — but IBKR uses code 399 as a generic order
/// message — e.g. *"Your order will not be placed at the exchange until
/// 09:30:00 US/Eastern"* — for an order that is in fact **accepted and held**
/// (it proceeds to `PreSubmitted`). We therefore report the order as
/// live-but-pending ([`PlacementOutcome::HeldPending`]) rather than rejected
/// when one of these codes arrives.
///
/// # ibapi 4.0 splits code 399 by message text
///
/// `is_warning_message` now classifies a 399 whose text carries a `Warning:`
/// line as a warning, and `classify_error` routes a warning owned by a
/// request-bound subscription as a non-terminal `RoutedItem::Notice` rather
/// than a stream-ending `RoutedItem::Error`. `timeout_iter_data` drops notices,
/// so the two forms now reach [`await_order_placement`] differently:
///
/// - **399 carrying a `Warning:` line** — dropped, and the subscription stays
///   open. The eventual `OrderStatus(PreSubmitted)` therefore arrives on the
///   placement subscription itself and yields
///   [`PlacementOutcome::Accepted`] without this list being consulted. Under
///   ibapi 3.x that status was reachable only via the order-update/account
///   stream, because the notice had already closed the subscription.
/// - **399 without one** — still `Err(Error::Notice)`, still closes the
///   subscription, and is still matched against this list.
///
/// Re-verified against ibapi 4.1.0, which reworked this classification: the
/// warning band widened to `2100..=2199`, `classify_error`'s predicate became
/// `is_informational_code`, and 317 joined the data advisories. The change is
/// strictly additive and 399 is in neither the advisory nor the system list, so
/// both forms above route exactly as described. Re-verified against ibapi 5.0.0, which
/// routes an error frame by whether its id is an order's or a request's, and moves 316, 354
/// and 366 out of the order-rejection category: 399 routes to its order as before, and the
/// warning predicate is unchanged.
///
/// The list stays load-bearing for the second form. It documents the known gap
/// between ibapi's range heuristic and IBKR's actual protocol semantics; if
/// IBKR adds further informational codes, in the 200-399 range or outside it as
/// 404 is, an out-of-RTH placement test will surface them and they can be added here.
///
/// # Code 404: held for a short-sale locate
///
/// *"Shares for this order are not immediately available for short sale. The order will be
/// held while we attempt to locate the shares."* IBKR keeps the order working and transmits it
/// once shares are found, or ends it when its time in force runs out. Since ibapi 6.2, 404 is a
/// `NoticeCategory::Warning`, which ibapi drops from the placement subscription: the order's
/// `Submitted` status that follows it decides the placement. ibapi 5.x classified it as an
/// error, which ended the subscription as `Err(Error::Notice)`, like the second form of 399
/// above. The code stays in this list so that a 404 still arriving as an error, on a placement
/// or an amend, reads as the hold it is: reporting it as a rejection would tell the caller a
/// live order is dead while it can still fill.
const INFORMATIONAL_ORDER_CODES: &[i32] = &[399, 404];

/// Outcome of awaiting the initial status on an order-placement subscription.
///
/// The authoritative acceptance/rejection signal in the IBKR protocol is the
/// `OrderStatus` event, not an error notice — see [`await_order_placement`].
///
/// Every variant carries a distinct order-placement outcome that callers must
/// dispatch on; dropping a value would silently discard the order's status.
#[must_use]
#[derive(Debug)]
enum PlacementOutcome {
    /// The order was acknowledged by IB and its order-id mapping must be
    /// retained so the account stream can resolve its terminal/fill state. This
    /// covers the working statuses (`Submitted`/`PreSubmitted`/`PendingSubmit`),
    /// an immediate `Filled`, and the transitional cancel states
    /// (`ApiCancelled`/`PendingCancel`) that precede a confirmed terminal status.
    /// Carries the filled quantity reported with the status.
    Accepted { filled: f64 },
    /// IB ended the order as `Cancelled` before reporting it working, as it does an
    /// immediate-or-cancel or fill-or-kill order's unfilled remainder (IB has no expired status).
    /// The order was placed, and may have filled in part first, so this is not a refusal: the
    /// placement answers it ended ([`ended_at_placement`]), freeing its client order id but keeping
    /// its IB order id's entry for its executions. Carries that status.
    ///
    /// The answer carries no cause from IB: IB gives one only in the notice after the status, which
    /// the placement does not wait for. The account stream's report of the same end carries it.
    Cancelled(ibapi::orders::OrderStatus),
    /// A terminal rejection: an `Inactive` `OrderStatus`, a genuine non-informational TWS notice,
    /// or an ibapi error other than transport loss (see [`is_transport_loss`]). Carries the
    /// human-readable reason.
    Rejected(String),
    /// The order exists, but the placement subscription could not classify its
    /// state: either an informational notice (see
    /// [`INFORMATIONAL_ORDER_CODES`]) closed the subscription, or TWS reported
    /// a status ibapi does not model (`OrderStatusKind::Unknown`). Either way
    /// the order is live/held and its authoritative status will arrive via the
    /// order-update/account stream. Carries the notice or status text.
    HeldPending(String),
    /// The subscription ended — or [`PLACEMENT_STATUS_TIMEOUT`] elapsed, or the
    /// transport was lost — without any terminal status or informational
    /// notice. The order may or may not have been accepted; resolve via the
    /// order-update/account stream.
    NoStatus,
}

/// Whether `e` is a transport loss `ibapi` recovers from by reconnecting by itself, so that the
/// same request may succeed once it has: a [`ConnectivityError`].
///
/// `Reconnecting` is a request refused while `ibapi` reconnects, and `TwsLinkLost` an open-orders
/// listing refused while TWS's own link to IB is down; neither was written, and both clear without
/// the caller doing anything. Narrower than [`is_transport_loss`]: `ibapi` returns
/// `ConnectionFailed` only once it has given up reconnecting, and `Shutdown` once the client is
/// shut down, so retrying cannot help.
fn is_transient_transport_loss(e: &ibapi::Error) -> bool {
    matches!(
        e,
        ibapi::Error::ConnectionReset
            | ibapi::Error::Reconnecting
            | ibapi::Error::TwsLinkLost
            | ibapi::Error::Io(_)
    )
}

/// Whether `e` means the TWS transport was lost, as opposed to TWS or ibapi
/// answering the request.
///
/// `ibapi` fails in-flight requests with `ConnectionReset` the moment the socket drops, and
/// refuses new sends with `Reconnecting` until the reconnect has completed (`TwsLinkLost` while
/// TWS's own link to IB is down). None of them says what TWS did with an order already written.
fn is_transport_loss(e: &ibapi::Error) -> bool {
    matches!(
        e,
        ibapi::Error::ConnectionReset
            | ibapi::Error::Reconnecting
            | ibapi::Error::TwsLinkLost
            | ibapi::Error::ConnectionFailed
            | ibapi::Error::Shutdown
            | ibapi::Error::Io(_)
    )
}

/// What an `ibapi` error answering an account read means for its caller, naming the request
/// `what`.
///
/// - [`ConnectivityError::Socket`] for a transport loss `ibapi` recovers from by reconnecting by
///   itself (see [`is_transient_transport_loss`]): the same read may succeed once it has.
/// - [`ConnectivityError::Timeout`] when IB does not answer a request `ibapi` gives a deadline of
///   its own, such as the one for the login's accounts.
/// - [`UnindexedClientError::Internal`] for any other error, among them a client that has given
///   up reconnecting (`ConnectionFailed`) or has shut down (`Shutdown`): retrying cannot help.
///   Not [`ConnectivityError::Closed`], which a send reports for these: it says the request's
///   outcome is unknown, which means nothing for a read.
fn read_error(what: &str, e: ibapi::Error) -> UnindexedClientError {
    match e {
        e if is_transient_transport_loss(&e) => {
            ConnectivityError::Socket(format!("{what}: {e}")).into()
        }
        ibapi::Error::Timeout => {
            // `Timeout` carries no context, so the request that timed out is named here.
            warn!(
                what,
                "IBKR account read timed out: IB did not answer, or ibapi's reconnect outlasted \
                 the request's deadline"
            );
            ConnectivityError::Timeout.into()
        }
        e => UnindexedClientError::Internal(format!("{what}: {e}")),
    }
}

/// What `execution`'s trade is reported with, or `None` when it is not reported: another API
/// client's execution that `scope` leaves out, or one in a contract this client has not
/// registered.
///
/// An execution of this client's own order is reported even if the client no longer tracks the
/// order: after a restart, or once its id was reaped, it is still this client's fill. `time` is
/// its time as [`parse_ib_timestamp`] read it, carried to the trade.
fn resolve_execution(
    execution: &ibapi::orders::ExecutionData,
    scope: ExecutionScope,
    contracts: &ContractRegistry,
    time: Option<Timestamp>,
) -> Option<ResolvedExecution> {
    let ib_order_id = execution.execution.order_id;
    let con_id = execution.contract.contract_id;

    let Some((order_id, origin)) = scope.classify(&execution.execution) else {
        trace!(
            ib_order_id,
            api_client_id = execution.execution.client_id,
            "ExecutionData for another API client's order, dropping \
             (IbkrConfig::other_clients_fills is off)"
        );
        return None;
    };
    let Some(instrument) = contracts.get_name_by_con_id(con_id) else {
        if origin == TradeOrigin::External {
            // Another client's trading in a contract this one does not follow: expected, and on
            // a busy account frequent.
            debug!(
                ib_order_id,
                con_id,
                exec_id = %execution.execution.execution_id,
                "Another API client's ExecutionData in a contract this client has not \
                 registered, dropping"
            );
        } else {
            // A fill of this client's order, or a liquidation, moved the account's position, and
            // no trade will report it. One line per such execution, so no louder than the fills.
            warn!(
                ib_order_id,
                con_id,
                exec_id = %execution.execution.execution_id,
                %origin,
                "ExecutionData in a contract this client has not registered, dropping"
            );
        }
        return None;
    };
    Some(ResolvedExecution {
        instrument,
        order_id,
        origin,
        time,
    })
}

/// How long a listing read waits for IB's next message before giving up on the read.
///
/// IB sends a listing in one burst and then marks its end, so a pause this long means TWS has
/// stalled, not that the listing is long.
const LISTING_STALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Read one IB listing, passing each item to `on_item`, until IB marks the end of the listing or
/// `on_item` breaks.
///
/// `next` is the subscription's `next_timeout`. That answers `None` at the end marker, when its
/// wait runs out, and when `ibapi` drops the subscription's channel. Only the first and last
/// return early (see [`recovery::returned_early`]), so an early `None` is the end of the listing
/// only while `connected` still says the client is connected.
///
/// # Errors
/// Whenever what was read is not the whole listing, so that it is not mistaken for it:
/// - [`ConnectivityError::Socket`] when the connection is gone when the listing stops, or
///   `ibapi` fails the read with a transport loss it recovers from (see [`read_error`]);
/// - [`ConnectivityError::Timeout`] when IB sends nothing for `stall_timeout`
///   ([`LISTING_STALL_TIMEOUT`] outside tests) before the end of the listing;
/// - [`UnindexedClientError::Internal`], naming `what`, when IB or `ibapi` answers with any other
///   error.
///
/// # Known limitation
/// A connection that drops and is restored between the last item and that check reads as the end
/// of the listing. `ibapi` fails a request in flight when its socket drops, which surfaces here as
/// an error first, so this needs the drop to lose that error too.
fn read_listing<T>(
    what: &str,
    stall_timeout: std::time::Duration,
    connected: impl Fn() -> bool,
    next: impl FnMut(
        std::time::Duration,
    ) -> Option<Result<ibapi::subscriptions::SubscriptionItem<T>, ibapi::Error>>,
    on_item: impl FnMut(T) -> ControlFlow<()>,
) -> Result<(), UnindexedClientError> {
    read_listing_items(what, stall_timeout, connected, next, on_item)
        .map_err(|e| e.into_client_error(what))
}

/// Why a listing read ended short of IB's end-of-listing marker: see [`read_listing`].
#[derive(Debug, Error)]
enum ListingError {
    /// IB answered the request with an error.
    #[error(transparent)]
    Ibapi(ibapi::Error),
    /// The connection was gone when the listing stopped.
    #[error("the connection dropped before the end of the listing")]
    Dropped,
    /// IB sent nothing for this long before the end of the listing.
    #[error("IB sent nothing for {0:?} before the end of the listing")]
    Stalled(std::time::Duration),
}

impl ListingError {
    /// What this means for an account read's caller, naming the listing `what`: see
    /// [`read_listing`].
    fn into_client_error(self, what: &str) -> UnindexedClientError {
        match self {
            Self::Ibapi(e) => read_error(what, e),
            e @ Self::Dropped => ConnectivityError::Socket(format!("{what}: {e}")).into(),
            Self::Stalled(stall_timeout) => {
                // `Timeout` carries no context, so the listing that stalled is named here.
                warn!(
                    what,
                    ?stall_timeout,
                    "IB stopped sending an IBKR listing before its end"
                );
                ConnectivityError::Timeout.into()
            }
        }
    }
}

/// [`read_listing`], keeping why the read failed for a caller that tells IB's errors apart.
/// `what` only names the listing in the notices logged during the read.
fn read_listing_items<T>(
    what: &str,
    stall_timeout: std::time::Duration,
    connected: impl Fn() -> bool,
    mut next: impl FnMut(
        std::time::Duration,
    ) -> Option<Result<ibapi::subscriptions::SubscriptionItem<T>, ibapi::Error>>,
    mut on_item: impl FnMut(T) -> ControlFlow<()>,
) -> Result<(), ListingError> {
    use ibapi::subscriptions::SubscriptionItem;

    loop {
        let waited = std::time::Instant::now();
        match next(stall_timeout) {
            Some(Ok(SubscriptionItem::Data(item))) => {
                if on_item(item).is_break() {
                    return Ok(());
                }
            }
            Some(Ok(SubscriptionItem::Notice(notice))) => {
                debug!(%notice, what, "Notice during an IBKR listing read");
            }
            // The listing lost items, so it is incomplete.
            Some(Ok(SubscriptionItem::Gap(gap))) => {
                return Err(ListingError::Ibapi(ibapi::Error::Gap(gap)));
            }
            Some(Err(e)) => return Err(ListingError::Ibapi(e)),
            None if recovery::returned_early(waited.elapsed(), stall_timeout) => {
                if !connected() {
                    return Err(ListingError::Dropped);
                }
                return Ok(());
            }
            None => return Err(ListingError::Stalled(stall_timeout)),
        }
    }
}

/// IB's error code for a contract description that matches no contract ("No security definition
/// has been found for the request").
const NO_SECURITY_DEFINITION_CODE: i32 = 200;

/// Resolve `contract` through IB's contract details: see [`IbkrClient::resolve_contract`].
fn resolve_contract_blocking(
    client: &Client,
    contract: &ibapi::contracts::Contract,
) -> Result<ibapi::contracts::Contract, ResolveContractError> {
    let subscription = client
        .contract_details(contract)
        .subscribe()
        .map_err(contract_details_error)?;
    let mut matches = Vec::new();
    let read = read_listing_items(
        "contract_details",
        LISTING_STALL_TIMEOUT,
        || client.is_connected(),
        |timeout| subscription.next_timeout(timeout),
        |details: ibapi::contracts::ContractDetails| {
            matches.push(details.contract);
            ControlFlow::Continue(())
        },
    );
    classify_contract_details(read, matches)
}

/// The resolved contract from a contract-details read: its one match, or why there is not one.
fn classify_contract_details(
    read: Result<(), ListingError>,
    mut matches: Vec<ibapi::contracts::Contract>,
) -> Result<ibapi::contracts::Contract, ResolveContractError> {
    match read {
        Ok(()) => {}
        Err(ListingError::Ibapi(e)) => return Err(contract_details_error(e)),
        Err(e @ ListingError::Dropped) => {
            return Err(ConnectivityError::Socket(e.to_string()).into());
        }
        Err(ListingError::Stalled(_)) => return Err(ConnectivityError::Timeout.into()),
    }
    if matches.len() > 1 {
        return Err(ResolveContractError::Ambiguous { matches });
    }
    matches.pop().ok_or(ResolveContractError::NoMatch)
}

/// What an `ibapi` error answering a contract-details request means for the resolution.
fn contract_details_error(e: ibapi::Error) -> ResolveContractError {
    match e {
        // IB answers a description that matches nothing with this error, not an empty listing.
        ibapi::Error::Notice(notice) if notice.code == NO_SECURITY_DEFINITION_CODE => {
            ResolveContractError::NoMatch
        }
        ibapi::Error::Notice(notice) => ResolveContractError::Refused {
            code: notice.code,
            message: notice.message,
        },
        e if is_transient_transport_loss(&e) => ConnectivityError::Socket(e.to_string()).into(),
        e => ResolveContractError::Failed(e.to_string()),
    }
}

/// Serializes the reads of IB's order listings.
///
/// IB answers an open-orders or completed-orders request without naming the request, so `ibapi`
/// copies each answer to every such request of the kind in flight. Two reads at once would each
/// see the other's orders, and one could stop at the other's end marker, short of its own
/// listing. Each read holds this for its whole length.
#[derive(Debug, Clone, Default)]
struct ListingLock(Arc<Mutex<()>>);

impl ListingLock {
    /// Read IB's listing of every API client's open orders, each order followed by its status.
    ///
    /// # Errors
    /// As [`read_listing`].
    fn open_orders(
        &self,
        client: &Client,
    ) -> Result<Vec<ibapi::orders::Orders>, UnindexedClientError> {
        let _serial = self.0.lock();
        let subscription = client
            .all_open_orders()
            .map_err(|e| read_error("open_orders", e))?;
        let mut listing = Vec::new();
        read_listing(
            "open_orders",
            LISTING_STALL_TIMEOUT,
            || client.is_connected(),
            |timeout| subscription.next_timeout(timeout),
            |item| {
                listing.push(item);
                ControlFlow::Continue(())
            },
        )?;
        Ok(listing)
    }

    /// Read IB's listing of the account's completed orders: every API client's, and those
    /// entered in TWS. Each item is handed to `on_item` as it arrives, since the listing can be
    /// long and only a few of its orders are wanted.
    ///
    /// # Errors
    /// As [`read_listing`].
    fn completed_orders(
        &self,
        client: &Client,
        mut on_item: impl FnMut(ibapi::orders::CompletedOrder),
    ) -> Result<(), UnindexedClientError> {
        let _serial = self.0.lock();
        let subscription = client
            .completed_orders(ibapi::orders::ApiOnly::No)
            .map_err(|e| read_error("completed_orders", e))?;
        read_listing(
            "completed_orders",
            LISTING_STALL_TIMEOUT,
            || client.is_connected(),
            |timeout| subscription.next_timeout(timeout),
            |item| {
                on_item(item);
                ControlFlow::Continue(())
            },
        )
    }
}

/// The accounts the login manages, as IB lists them now.
///
/// `ibapi` holds this request while the client is down, until the reconnect ends or the request's
/// 30 s deadline passes. So none is sent then, and this fails at once.
///
/// # Errors
/// As [`read_error`], and [`UnindexedClientError::Internal`] if IB lists no account.
fn login_accounts(client: &Client) -> Result<Vec<AccountId>, UnindexedClientError> {
    const WHAT: &str = "managed accounts";
    if !client.is_connected() {
        // `ibapi` refuses a request that has an ID at once, saying whether it is reconnecting or
        // has given up. If it takes this one, the client is connected again.
        let accepted = client
            .account_updates_multi(LedgerOnly::Yes)
            .subscribe()
            .map_err(|e| read_error(WHAT, e))?;
        drop(accepted);
    }
    let accounts = client.managed_accounts().map_err(|e| read_error(WHAT, e))?;
    if accounts.is_empty() {
        // `ibapi` also answers with no accounts when the session ends mid-request.
        return Err(UnindexedClientError::Internal(
            "no managed accounts: IB listed none, or the session ended".to_string(),
        ));
    }
    Ok(accounts.into_iter().map(AccountId).collect())
}

/// Read the balances of `accounts`, each stamped with the time the first request was sent.
///
/// `request` asks IB for one listing of an account's values, given a name for it in errors, and
/// returns what reads its next item.
///
/// # Errors
/// As [`read_account_values`] and [`require_cash_row`]: never the balances of only some accounts.
fn read_balances<Next>(
    accounts: &[AccountId],
    stall_timeout: std::time::Duration,
    connected: impl Fn() -> bool,
    request: impl Fn(&str, &AccountId, LedgerOnly) -> Result<Next, UnindexedClientError>,
) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError>
where
    Next: FnMut(
        std::time::Duration,
    ) -> Option<
        Result<ibapi::subscriptions::SubscriptionItem<AccountUpdateMulti>, ibapi::Error>,
    >,
{
    // The values describe the accounts no earlier than this.
    let sent = Timestamp::now();
    let mut aggregator = BalanceAggregator::new();
    for account in accounts {
        // Two listings, since the one with `AvailableFunds` leaves some ledger rows ambiguous: see
        // `BalanceAggregator`. Both are requested before either is read, so that they describe the
        // account at nearly the same time.
        let ledger_name = format!("ledger of {account}");
        let values_name = format!("account values of {account}");
        let ledger = request(&ledger_name, account, LedgerOnly::Yes)?;
        let values = request(&values_name, account, LedgerOnly::No)?;

        read_account_values(&ledger_name, stall_timeout, &connected, ledger, |row| {
            aggregator.process_ledger(row);
        })?;
        require_cash_row(&aggregator, account)?;
        read_account_values(&values_name, stall_timeout, &connected, values, |row| {
            aggregator.process_account(row);
        })?;
        if !aggregator.has_available_funds(&account.0) {
            warn!(
                %account,
                "IB listed no AvailableFunds for the account; its free balances are not capped"
            );
        }
    }
    Ok(aggregator.to_balances(sent))
}

/// Hand each row of one account-values listing to `on_row`, up to IB's end of the listing.
///
/// Errors and stalls are surfaced rather than a partial listing accepted (see [`read_listing`]).
/// The subscription stays live after the listing, so its end is the `End` item, and a subscription
/// that stops before it fails the read.
fn read_account_values(
    what: &str,
    stall_timeout: std::time::Duration,
    connected: impl Fn() -> bool,
    next: impl FnMut(
        std::time::Duration,
    ) -> Option<
        Result<ibapi::subscriptions::SubscriptionItem<AccountUpdateMulti>, ibapi::Error>,
    >,
    mut on_row: impl FnMut(&AccountMultiValue),
) -> Result<(), UnindexedClientError> {
    let mut ended = false;
    read_listing(
        what,
        stall_timeout,
        connected,
        next,
        |update| match update {
            AccountUpdateMulti::AccountMultiValue(row) => {
                on_row(&row);
                ControlFlow::Continue(())
            }
            AccountUpdateMulti::End => {
                ended = true;
                ControlFlow::Break(())
            }
        },
    )?;
    if !ended {
        return Err(UnindexedClientError::Internal(format!(
            "{what}: the subscription ended before the end of the listing"
        )));
    }
    Ok(())
}

/// Fail unless `account`'s ledger gave a cash balance.
///
/// IB's ledger always has one, if only in its `BASE` row, so without one the account's balances
/// were not read. Leaving them out would say that the account holds nothing.
fn require_cash_row(
    aggregator: &BalanceAggregator,
    account: &AccountId,
) -> Result<(), UnindexedClientError> {
    if aggregator.has_cash_row(&account.0) {
        return Ok(());
    }
    Err(UnindexedClientError::Internal(format!(
        "ledger of {account}: IB listed no cash balance for any currency"
    )))
}

/// Fail with [`ApiError::InstrumentInvalid`] on the first of `instruments` that IB's reports
/// cannot be attributed to: one not registered under that exact name, case included. IB reports
/// fills, order listings and positions by contract ID, and the registry maps an ID back only to
/// the name it was registered under. A read filtered to such an instrument would otherwise report
/// it empty, or leave it out, without having read anything about it.
fn check_instruments(
    contracts: &ContractRegistry,
    instruments: &[InstrumentNameExchange],
) -> Result<(), UnindexedClientError> {
    match instruments
        .iter()
        .find(|instrument| !contracts.contains(instrument))
    {
        None => Ok(()),
        Some(instrument) => Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(
            instrument.clone(),
            "not in this client's contract registry, which matches names exactly, case included"
                .to_string(),
        ))),
    }
}

/// Read one account's positions into `positions`, returning whether IB marked the end of the
/// listing before [`POSITION_STALL_TIMEOUT`] passed without a report.
///
/// Positions-multi rather than `positions()`: its replies carry this request's ID, while
/// `positions()` replies carry none and reach every open positions subscription, so another read's
/// listing, end marker and all, could end this one early. IB documents the account parameter as
/// optional only for a login with a single account, so it is always given.
///
/// Only reports for a registered instrument, and in `instruments` when that is given, are kept.
fn read_account_positions(
    client: &Client,
    account: AccountId,
    contracts: &ContractRegistry,
    instruments: Option<&HashSet<InstrumentNameExchange>>,
    positions: &mut PositionAggregator,
) -> Result<bool, UnindexedClientError> {
    use ibapi::accounts::{Position, PositionUpdateMulti};

    let subscription = client
        .positions_multi()
        .account(account.clone())
        .subscribe()
        .map_err(|e| read_error(&format!("positions of {account}"), e))?;

    for update in subscription.timeout_iter_data(POSITION_STALL_TIMEOUT) {
        // Surface subscription errors rather than returning partial positions
        // (a truncated snapshot could be misread as positions having closed).
        let update =
            update.map_err(|e| read_error(&format!("positions subscription of {account}"), e))?;
        let position = match update {
            PositionUpdateMulti::Position(position) => Position {
                account: position.account,
                contract: position.contract,
                position: position.position,
                average_cost: position.average_cost,
            },
            // The subscription stays live after the listing, streaming changes; this read wants
            // the listing alone. Dropping the subscription cancels it.
            PositionUpdateMulti::End => return Ok(true),
        };
        let Some(instrument) = contracts.get_name_by_con_id(position.contract.contract_id) else {
            continue;
        };
        if instruments.is_some_and(|filter| !filter.contains(&instrument)) {
            continue;
        }
        positions.process(instrument, position);
    }
    Ok(false)
}

/// The report of an order IB reported `Cancelled`, held by the account stream's reader for the
/// error 202 that follows it (see [`OrderUpdateReader::forward`]).
struct HeldEnd {
    ib_id: i32,
    report: UnindexedOrderReport,
}

impl HeldEnd {
    /// Send the held report on `read`, the read after it, with the reason of the order's 202 when
    /// `read` is that 202.
    fn release(self, read: &order_reads::Read, sink: &recovery::EventSink) -> Released {
        use ibapi::subscriptions::SubscriptionItem;
        use order_reads::{Answer202, Read};

        let answer = match read {
            Read::Item(Ok(SubscriptionItem::Notice(notice))) => {
                order_reads::answer_202(notice, self.ib_id)
            }
            Read::TimedOut => {
                debug!(
                    ib_order_id = self.ib_id,
                    "No error 202 followed an order's Cancelled within the wait"
                );
                Answer202::NotThisOrder
            }
            _ => Answer202::NotThisOrder,
        };
        let (reason, released) = match answer {
            Answer202::NotThisOrder => (None, Released::Alone),
            Answer202::NoReason => (None, Released::Joined),
            Answer202::Reason(reason) => (Some(reason), Released::Joined),
        };
        if sink.send(self.into_event(reason)) {
            released
        } else {
            Released::StreamGone
        }
    }

    /// The account event for the held report, with `reason`, when given, as its order's.
    fn into_event(mut self, reason: Option<EndReason>) -> UnindexedAccountEvent {
        if let Some(reason) = reason {
            match &mut self.report.order.state {
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    cancelled.reason = Some(reason);
                }
                OrderState::Inactive(InactiveOrderState::Expired(expired)) => {
                    expired.reason = Some(reason);
                }
                // A `Cancelled` status is reported only as one of the two; should that change, the
                // reason must not vanish unseen.
                other => warn!(
                    ib_order_id = self.ib_id,
                    %reason,
                    state = ?other,
                    "IB's reason for ending an order has no place in the order's reported state"
                ),
            }
        }
        order_report_event(self.report)
    }
}

/// How a held report was released.
enum Released {
    /// With the order's 202, which the read was and which is now used up.
    Joined,
    /// Without it: the read is still to be handled.
    Alone,
    /// The account stream no longer takes events.
    StreamGone,
}

/// The account event reporting `report`.
fn order_report_event(report: UnindexedOrderReport) -> UnindexedAccountEvent {
    UnindexedAccountEvent {
        exchange: ExchangeId::Ibkr,
        kind: AccountEventKind::OrderSnapshot(Snapshot::new(report)),
    }
}

/// How the reader logs a notice IB sent on the order-update subscription that it does not use.
#[derive(Debug, PartialEq)]
enum NoticeLog {
    /// A 202 with a reason the reader did not give to a held report: another frame came between it
    /// and the order's `Cancelled`, or the reader held no `Cancelled` for the order (one it does not
    /// track, or a 202 before the status). Logged at `warn!`, to keep the reason observable.
    LateReason(EndReason),
    /// A 202 with no reason: the confirmation of a cancel. Logged at `debug!`.
    CancelConfirmed,
    /// Any other notice. Logged at `warn!`, as `ibapi` logs a notice it filters out of a read.
    Other,
}

impl NoticeLog {
    fn of(notice: &ibapi::notices::Notice) -> Self {
        use order_reads::Answer202;
        // A 202 names its order by its request id; any other notice has nothing for an order.
        let Some(ib_id) = notice.request_id else {
            return Self::Other;
        };
        match order_reads::answer_202(notice, ib_id) {
            Answer202::NotThisOrder => Self::Other,
            Answer202::NoReason => Self::CancelConfirmed,
            Answer202::Reason(reason) => Self::LateReason(reason),
        }
    }
}

/// Log a notice IB sent on the order-update subscription that the reader does not use.
fn log_order_notice(notice: &ibapi::notices::Notice) {
    match NoticeLog::of(notice) {
        NoticeLog::LateReason(reason) => warn!(
            ib_order_id = ?notice.request_id,
            %reason,
            "IB gave a reason for ending an order that no held report of the order took: it \
             came after another frame, or the order was not tracked"
        ),
        NoticeLog::CancelConfirmed => {
            debug!(ib_order_id = ?notice.request_id, "IB confirmed an order's cancel");
        }
        NoticeLog::Other => warn!(%notice, "IBKR order-update notice"),
    }
}

/// What the account stream's reader holds to turn IB's order updates into account events.
struct OrderUpdateReader {
    scope: ExecutionScope,
    contracts: ContractRegistry,
    /// The gateway's time zone, for a good-till-date that names none.
    session_zone: Option<TimeZone>,
    order_ids: OrderIdMap,
    pending_cancels: PendingCancels,
    exec_buffer: ExecutionBuffer,
    clock: OrderClock,
    /// The IB orders whose terms an `OpenOrder` has just restated, until the `OrderStatus` IB
    /// sends after it, which carries the fill, reports them. IB sends the two back to back; an
    /// `OpenOrder` that no status follows leaves its id here until the id's next `OpenOrder` or
    /// status, or the stream's end, so the set holds at most the ids this stream has seen.
    restated: fnv::FnvHashSet<i32>,
}

impl OrderUpdateReader {
    /// Forward `updates`, from `ibapi`'s order-update subscription, to `sink` as account events,
    /// until the subscription ends or the account stream does.
    ///
    /// A closed stream is noticed on the next update, whether or not that update would be
    /// forwarded, so the thread running this releases `ibapi`'s single order-update slot as soon as
    /// TWS sends anything.
    ///
    /// `ibapi` ends the subscription with [`ibapi::Error::Shutdown`] when the client shuts down for
    /// good, and the stream is terminated with [`recovery::CLIENT_SHUT_DOWN`].
    ///
    /// # Terms
    ///
    /// IB sends an order's terms in an `OpenOrder`, when the order is placed or modified and when the
    /// open orders are listed, each followed by the order's `OrderStatus`. An `OpenOrder` of an order
    /// this client tracks [restates](OrderIdMap::restate) its terms, and the report of the status
    /// after it states them, with the fill the status carries. Every other status report states
    /// none. IB gives neither frame a time, so the report is stamped by [`OrderClock`] as it is
    /// made, in the order this one thread receives the frames, which is the order IB sent them.
    ///
    /// # Why IB ended an order
    ///
    /// IB names the cause of a cancel only in the error 202 it sends right after the `Cancelled`
    /// status. The report of a `Cancelled` (an [`Expired`] read from one included) is therefore
    /// held until the next read: if that is the order's 202 with a reason, the reason becomes the
    /// report's, as [`EndReason::Other`], in place of [`EndReason::Requested`] (a cancel this
    /// client asked for brings a 202 with no reason, so a reason means IB ended the order for its
    /// own cause). Anything else releases the report as it was, first, so the stream keeps IB's
    /// order. The read waits at most [`END_REASON_WAIT`](order_reads::END_REASON_WAIT) for it.
    ///
    /// Recovery learns that an order ended when its report is sent, so a recovery check of IB's
    /// ended orders inside the hold (normally the same millisecond) may report the order's end
    /// itself, and the held report then follows it.
    fn forward(&mut self, mut updates: impl order_reads::OrderUpdates, sink: &recovery::EventSink) {
        use ibapi::{
            orders::{OrderStatusKind, OrderUpdate},
            subscriptions::SubscriptionItem,
        };
        use order_reads::Read;

        // The report of a `Cancelled`, held for the 202 that follows it.
        let mut held: Option<HeldEnd> = None;
        loop {
            let read = updates.read(held.as_ref().map(|_| order_reads::END_REASON_WAIT));
            // Recovery ended the stream, or the consumer dropped it. Stop on this read rather than
            // the next one that would be forwarded, which may never come.
            if !sink.is_open() {
                return;
            }
            if let Some(end) = held.take() {
                match end.release(&read, sink) {
                    Released::Joined => continue,
                    Released::Alone => {}
                    Released::StreamGone => return,
                }
            }
            let update = match read {
                Read::TimedOut => continue,
                Read::Ended => break,
                Read::Item(Ok(SubscriptionItem::Data(update))) => update,
                Read::Item(Ok(SubscriptionItem::Notice(notice))) => {
                    log_order_notice(&notice);
                    continue;
                }
                // `ibapi` reports its socket reconnect as a gap here too. Updates TWS sent while
                // the socket was down are lost; the recovery watcher, which reads the same gap on
                // the notice stream, recovers their fills.
                Read::Item(Ok(SubscriptionItem::Gap(gap))) => {
                    info!(%gap, "IBKR order update stream gap; fill recovery takes it");
                    continue;
                }
                Read::Item(Err(ibapi::Error::Shutdown)) => {
                    warn!("IBKR client shut down; terminating the account stream");
                    sink.terminate(StreamTerminationReason::Error(
                        recovery::CLIENT_SHUT_DOWN.to_string(),
                    ));
                    return;
                }
                Read::Item(Err(e)) => {
                    // ibapi's own reconnect does not surface here (see the
                    // recovery module), so an error on the subscription is terminal.
                    // Surface it in-band as StreamTerminated(Error) so the caller
                    // gets a programmatic signal rather than inferring EOF.
                    // (best-effort — a no-op if the consumer already dropped rx.)
                    error!(error = %e, "Order stream subscription error");
                    sink.terminate(StreamTerminationReason::Error(e.to_string()));
                    return;
                }
            };
            let event = match update {
                // IB numbers orders per API client. `ibapi` keeps other clients' order statuses off
                // this stream, but only by reading the client id from the frame, so this check stays.
                OrderUpdate::OrderStatus(status)
                    if status.client_id != self.scope.api_client_id =>
                {
                    trace!(
                        ib_order_id = status.order_id,
                        api_client_id = status.client_id,
                        "OrderStatus for another API client's order, dropping"
                    );
                    None
                }
                OrderUpdate::OrderStatus(status) => {
                    let ib_id = status.order_id;
                    let terms_restated = self.restated.remove(&ib_id);
                    // Single-lock methods for the terminal statuses, to avoid read+write. Each ends
                    // the order, freeing its client id. Only `Cancelled`/`Inactive` remove its
                    // entry: a `Filled` order's is retained so late-arriving
                    // ExecutionData/CommissionAndFeesReport events still resolve it (reaped later
                    // by `OrderIdMap::clear_stale`). An order still marked placing ended as it was
                    // placed: read as the placement reads it, so that both report its end alike,
                    // whichever reads it first.
                    let later = |(client_id, ctx)| (client_id, ctx, StatusSeen::Later);
                    let lookup_result = match status.status {
                        OrderStatusKind::Cancelled | OrderStatusKind::Inactive => self
                            .order_ids
                            .remove_ended(ib_id)
                            .map(|(client_id, ctx, placing)| {
                                let seen = if placing {
                                    StatusSeen::AtPlacement
                                } else {
                                    StatusSeen::Later
                                };
                                (client_id, ctx, seen)
                            }),
                        OrderStatusKind::Filled => {
                            self.order_ids.release_client_id(ib_id).map(later)
                        }
                        _ => self.order_ids.get_client_id_and_context(ib_id).map(later),
                    };

                    match lookup_result {
                        // An order that already ended, whose id now names a later order: IB re-sent
                        // a status for it. Forwarded under the id, it would be read as the later
                        // order's, and a re-sent `Filled` would end that order.
                        Some((client_id, _, _))
                            if self.order_ids.names_other_order(&client_id, ib_id) =>
                        {
                            // Its end is not reported, so nothing else would clear a cancel of it
                            // this client sent.
                            let _ = self.pending_cancels.remove(ib_id);
                            debug!(
                                ib_order_id = ib_id,
                                cid = %client_id,
                                "OrderStatus for an ended order whose client order id names a later order, dropping"
                            );
                            None
                        }
                        Some((client_id, ctx, seen)) => {
                            let order = make_order_from_status(
                                &status,
                                client_id,
                                &ctx,
                                &self.pending_cancels,
                                self.clock.now(),
                                seen,
                            );
                            // `ctx` holds the terms the `OpenOrder` before this status restated.
                            let report = if terms_restated {
                                let reported = ReportedTerms::from_read(
                                    &order.kind,
                                    order.price,
                                    order.quantity,
                                );
                                OrderReport::new(order, reported)
                            } else {
                                OrderReport::state_only(order)
                            };
                            if status.status == OrderStatusKind::Cancelled {
                                held = Some(HeldEnd { ib_id, report });
                                None
                            } else {
                                Some(order_report_event(report))
                            }
                        }
                        None => {
                            debug!(ib_order_id = ib_id, "OrderStatus for unknown order ID");
                            None
                        }
                    }
                }
                OrderUpdate::OpenOrder(data)
                    if data.order.client_id != self.scope.api_client_id =>
                {
                    trace!(
                        ib_order_id = data.order.order_id,
                        api_client_id = data.order.client_id,
                        "OpenOrder for another API client's order, dropping"
                    );
                    None
                }
                OrderUpdate::OpenOrder(data) => {
                    self.restate(&data);
                    None
                }
                OrderUpdate::ExecutionData(exec) => {
                    // ibapi copies an executions request's answers here too; they
                    // are not fills happening now, and recovery emits its own.
                    if recovery::is_replayed_execution(&exec) {
                        trace!(
                            exec_id = %exec.execution.execution_id,
                            request_id = exec.request_id,
                            "ExecutionData answering an executions request, skipping"
                        );
                        continue;
                    }
                    let time = execution::parse_ib_timestamp(
                        &exec.execution.time,
                        self.session_zone.as_ref(),
                    );
                    // IB stamped it, whoever the execution is for: it samples the stream's clock,
                    // which places fill recovery's span on IB's clock.
                    if let Some(time) = time {
                        sink.observe_stamp(time);
                    }
                    let Some(resolved) =
                        resolve_execution(&exec, self.scope, &self.contracts, time)
                    else {
                        continue;
                    };
                    // Logged on arrival, so the correction is seen even if no commission report
                    // ever completes it.
                    if ExecutionRevision::parse(&exec.execution.execution_id)
                        .is_some_and(|revision| revision.is_correction())
                    {
                        warn!(
                            exec_id = %exec.execution.execution_id,
                            instrument = %resolved.instrument,
                            price = exec.execution.price,
                            shares = exec.execution.shares,
                            "IBKR corrected an execution; it will be reported as TradeAmended if its \
                             commission report arrives"
                        );
                    }

                    self.exec_buffer.add_execution(exec, resolved);
                    None
                }
                OrderUpdate::CommissionAndFeesReport(report) => {
                    if let Some(trade) = self.exec_buffer.complete_with_commission(&report)
                        && !sink.send_execution(trade)
                    {
                        return;
                    }
                    None
                }
                _ => None,
            };

            if let Some(e) = event
                && !sink.send(e)
            {
                // The consumer dropped rx, or recovery ended the stream: either
                // way nothing more may be sent.
                return;
            }
        }

        // The subscription iterator ended without an error (e.g. clean
        // disconnect/unsubscribe, or ibapi giving up reconnecting). Still a
        // terminal stream death — surface it in-band so the consumer doesn't have
        // to infer it from channel EOF.
        sink.terminate(StreamTerminationReason::Error(
            "IBKR order-update stream ended".to_string(),
        ));
    }

    /// [`forward`](Self::forward) a subscription that sends `frames`, then ends.
    #[cfg(test)]
    fn forward_frames(
        &mut self,
        frames: impl IntoIterator<Item = Result<ibapi::orders::OrderUpdate, ibapi::Error>>,
        sink: &recovery::EventSink,
    ) {
        use ibapi::subscriptions::SubscriptionItem;
        let reads = frames
            .into_iter()
            .map(|frame| order_reads::Read::Item(frame.map(SubscriptionItem::Data)));
        self.forward(order_reads::Reads(reads), sink);
    }

    /// Restate the terms of the order IB sends in `data`, an `OpenOrder` of this API client's, if this
    /// client tracks it, and mark them for the report of the status that follows.
    ///
    /// The order is the one tracked under its IB order id only when it is in the same instrument and
    /// its order reference, if any, names the same client order id, as for a listing (IB numbers
    /// orders per API client and reuses the numbers across sessions). An order this client does not
    /// track is left to the listings, which adopt it. Terms that do not read back are not restated,
    /// nor terms IB has not validated yet ([`order::states_unvalidated_terms`]), and the status
    /// after them states none. A time in force this client does not map reads back
    /// as `Unreported` and is restated so (see [`OrderContext::with_terms_of`]).
    fn restate(&mut self, data: &ibapi::orders::OrderData) {
        let ib_id = data.order.order_id;
        // A status after an earlier `OpenOrder` of this order, if IB sent none, reports nothing it
        // did not restate.
        self.restated.remove(&ib_id);
        let Some((cid, held)) = self.order_ids.get_client_id_and_context(ib_id) else {
            trace!(
                ib_order_id = ib_id,
                "OpenOrder for an order this client does not track"
            );
            return;
        };
        let same_order = self
            .contracts
            .get_name_by_con_id(data.contract.contract_id)
            .as_ref()
            == Some(&held.instrument)
            && (data.order.order_ref.is_empty() || data.order.order_ref == cid.0.as_str());
        if !same_order {
            debug!(
                ib_order_id = ib_id,
                %cid,
                order_ref = %data.order.order_ref,
                "OpenOrder whose IB order id names another order this client tracks, not restating it"
            );
            return;
        }
        if order::states_unvalidated_terms(&data.order_state.status) {
            debug!(
                ib_order_id = ib_id,
                %cid,
                status = ?data.order_state.status,
                "OpenOrder with terms IB has not validated yet, not restating it"
            );
            return;
        }
        let stated = match held.with_terms_of(&data.order, self.session_zone.as_ref()) {
            Ok(stated) => stated,
            Err(reason) => {
                warn!(
                    ib_order_id = ib_id,
                    %cid,
                    %reason,
                    "IBKR order's terms cannot be read back; its reports keep the terms held"
                );
                return;
            }
        };
        let Some(before) = self.order_ids.restate(ib_id, &cid, stated.clone()) else {
            // Ended, and its entry reaped, since it was looked up.
            return;
        };
        // The algo is compared here, not in `same_terms`, which also decides whether a listed
        // order's terms await an amend.
        if !before.same_terms(&stated) || before.algo != stated.algo {
            debug!(
                ib_order_id = ib_id,
                %cid,
                from = ?(before.price, before.quantity, before.kind, before.time_in_force, &before.algo),
                to = ?(stated.price, stated.quantity, stated.kind, stated.time_in_force, &stated.algo),
                "IBKR restated an order's terms"
            );
        }
        self.restated.insert(ib_id);
    }
}

/// The message a worker thread panicked with.
fn panic_message(panic_info: &(dyn std::any::Any + Send)) -> String {
    panic_info
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic_info.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string())
}

/// Classify the error from a send (`place_order` / `cancel_order`) that failed
/// before TWS acknowledged anything, carrying `message` as the reason.
///
/// By whether ibapi wrote the request ([`ibapi::Error::is_unsent`]):
/// - **Refused unwritten while ibapi restores the connection** (`Reconnecting`, `TwsLinkLost`):
///   a transient [`OrderError::Connectivity`], which may be retried once the connection is back.
///   An open refused so is reported by [`open_send_error`] instead, as not placed.
/// - **Refused unwritten for any other reason** (`Validation`, `InvalidArgument`,
///   `OrderIdInRequestRange`, ...): a refusal, [`ApiError::OrderRejected`]. The same request fails
///   the same way.
/// - **Possibly written**, so its outcome is unknown, an [`OrderError::Connectivity`]:
///   - `Shutdown` or `ConnectionFailed`: [`ConnectivityError::Closed`], not transient. ibapi
///     has shut down or given up reconnecting, so the same client cannot retry it; a closed socket
///     fails a pending write with `Shutdown`.
///   - `Timeout`: [`ConnectivityError::Timeout`].
///   - Anything else, such as a `ConnectionReset` or `Io` that cut the write off:
///     [`ConnectivityError::Socket`].
fn send_error<AssetKey, InstrumentKey>(
    e: &ibapi::Error,
    message: String,
) -> OrderError<AssetKey, InstrumentKey> {
    let connectivity = match e {
        // ibapi 6.2 refuses only the open-order reads with `TwsLinkLost`; it is matched here so
        // that a send refused with it would read as one refused while reconnecting, which is what
        // it would mean.
        ibapi::Error::Reconnecting | ibapi::Error::TwsLinkLost => {
            ConnectivityError::Socket(message)
        }
        e if e.is_unsent() => return OrderError::Rejected(ApiError::OrderRejected(message)),
        ibapi::Error::Shutdown | ibapi::Error::ConnectionFailed => {
            ConnectivityError::Closed(message)
        }
        ibapi::Error::Timeout => ConnectivityError::Timeout,
        _ => ConnectivityError::Socket(message),
    };
    OrderError::Connectivity(connectivity)
}

/// Classify the error from a `place_order` that failed before TWS acknowledged
/// anything, as [`send_error`] does, except that a send ibapi refused unwritten while it restores
/// the connection (`Reconnecting`, `TwsLinkLost`) says the order was not placed:
/// [`NotPlacedReason::NotSent`], transient. A `ConnectionReset` or `Shutdown` stays an
/// [`OrderError::Connectivity`], whose outcome is unknown: the write may have reached TWS.
fn open_send_error<AssetKey, InstrumentKey>(
    e: &ibapi::Error,
    message: String,
) -> OrderError<AssetKey, InstrumentKey> {
    if matches!(e, ibapi::Error::Reconnecting | ibapi::Error::TwsLinkLost) {
        OrderError::NotPlaced(NotPlacedReason::NotSent(ConnectivityError::Socket(message)))
    } else {
        send_error(e, message)
    }
}

/// Forget the IB order id `ib_order_id` of an open that failed with `error`: the order was never
/// sent, or TWS rejected it (`Inactive` or a genuine notice).
///
/// Unless the open's outcome is unknown ([`OrderError::is_outcome_unknown`]): then TWS may have
/// placed the order, so the mapping stays, to route its status and fills on the account stream
/// while the order is looked up. If it was never placed, the mapping holds its client order id
/// until [`IbkrClient::clear_stale_order_ids`] clears it.
fn release_failed_open<AssetKey, InstrumentKey>(
    order_ids: &OrderIdMap,
    ib_order_id: i32,
    error: &OrderError<AssetKey, InstrumentKey>,
) {
    if !error.is_outcome_unknown() {
        order_ids.remove_by_ib_id(ib_order_id);
    }
}

/// What placing a single order came to, once IB answered it without refusing it.
enum Placed {
    /// Working, with the quantity IB reports filled.
    Working(Decimal),
    /// Ended at once (see [`PlacementOutcome::Cancelled`]), with the status that ended it.
    Ended(ibapi::orders::OrderStatus),
    /// Live or held, or not yet reported: the order stream resolves it.
    Unresolved,
}

/// Place the order and drive its placement subscription to what it came to.
fn place_and_await(
    client: &Client,
    ib_order_id: i32,
    contract: &ibapi::contracts::Contract,
    ib_order: &ibapi::orders::Order,
) -> Result<Placed, OrderError<AssetNameExchange, InstrumentNameExchange>> {
    let sub = match client.place_order(ib_order_id, contract, ib_order) {
        Ok(s) => s,
        Err(e) => return Err(open_send_error(&e, e.to_string())),
    };

    match await_order_placement(sub.timeout_iter_data(PLACEMENT_STATUS_TIMEOUT)) {
        PlacementOutcome::Accepted { filled } => {
            let filled = parse_decimal_or_warn(filled, "status.filled");
            Ok(Placed::Working(filled))
        }
        PlacementOutcome::Cancelled(status) => Ok(Placed::Ended(status)),
        // Inactive/unexpected status or a genuine notice/error.
        // Don't remove the mapping here — the outer match centralizes all
        // error-path removals.
        PlacementOutcome::Rejected(reason) => {
            Err(OrderError::Rejected(ApiError::OrderRejected(reason)))
        }
        // Held (informational notice, e.g. 399 until RTH or 404 for a short-sale
        // locate, or a status ibapi does not model): the order is live; its
        // authoritative status arrives via account_stream. Surface as
        // "no terminal status yet" (Open with zero fill), same as below.
        PlacementOutcome::HeldPending(notice) => {
            warn!(ib_order_id, %notice, "order held/pending; tracking via stream");
            Ok(Placed::Unresolved)
        }
        // Subscription exhausted/timed out without a terminal status.
        // Do NOT remove the mapping — ExecutionData/CommissionAndFeesReport may
        // still arrive via account_stream; clear_stale_order_ids() handles
        // stale mappings.
        PlacementOutcome::NoStatus => Ok(Placed::Unresolved),
    }
}

/// Drive an order-placement subscription to its initial [`PlacementOutcome`].
///
/// Shared by the single-order and bracket-leg placement paths. Consumes events
/// from a `place_order` subscription (typically `sub.timeout_iter_data(..)`)
/// until a decisive outcome is reached.
///
/// # Why notices are not blanket rejections
///
/// ibapi delivers a TWS error frame that it does not classify as a warning as
/// `Err(Error::Notice)`, and then closes the subscription. IB emits informational order
/// messages (e.g. code 399, order held until RTH, or 404, held for a short-sale locate) the
/// same way, so treating every `Err` as a rejection would falsely reject orders that are
/// actually live. We instead key off the notice code: known informational
/// codes yield [`PlacementOutcome::HeldPending`]; transport loss yields
/// [`PlacementOutcome::NoStatus`], because the order may already be live; all
/// other notices and errors yield [`PlacementOutcome::Rejected`]. The `OrderStatus`
/// event — when one is delivered before the closing notice — remains
/// authoritative.
///
/// ibapi 4.0 widened that warning classification beyond the `2100..=2169` range
/// to include code 0 and the `Warning:` form of code 399, and now routes a
/// warning owned by a request-bound subscription as a non-terminal notice that
/// `timeout_iter_data` drops rather than an `Err` that ends the stream. See
/// [`INFORMATIONAL_ORDER_CODES`] for what that changes here.
fn await_order_placement<I>(events: I) -> PlacementOutcome
where
    I: IntoIterator<Item = Result<ibapi::orders::PlaceOrder, ibapi::Error>>,
{
    use ibapi::orders::PlaceOrder;

    for event in events {
        let event = match event {
            Ok(event) => event,
            // Informational order message (e.g. 399 held until RTH, 404 held for a
            // short-sale locate): the order is accepted; ibapi has closed the
            // subscription, so stop here and let the update stream carry the real status.
            Err(ibapi::Error::Notice(n)) if INFORMATIONAL_ORDER_CODES.contains(&n.code) => {
                return PlacementOutcome::HeldPending(format!("[{}] {}", n.code, n.message));
            }
            // The socket dropped before TWS reported a status. ibapi 4.2 fails
            // in-flight requests at the drop rather than after the reconnect, so
            // this can arrive after TWS received the order: its fate is unknown,
            // not rejected.
            Err(e) if is_transport_loss(&e) => {
                warn!(error = %e, "transport lost while awaiting order placement; status unknown");
                return PlacementOutcome::NoStatus;
            }
            // Genuine notice (e.g. 201 reject) or another ibapi error.
            Err(e) => return PlacementOutcome::Rejected(e.to_string()),
        };

        if let PlaceOrder::OrderStatus(status) = event {
            use ibapi::orders::OrderStatusKind;
            match status.status {
                // `Filled` counts as accepted: a marketable order can fill before any working
                // status is delivered on the placement subscription — ibapi sends
                // `OrderStatus(Filled)` directly in that case. The order is live, not rejected; its
                // authoritative terminal/fill state arrives via the account stream. Report it
                // accepted so the order-id mapping is retained and the stream's
                // executions/commissions are captured (treating it as a rejection would remove the
                // mapping and drop those events).
                OrderStatusKind::Submitted
                | OrderStatusKind::PreSubmitted
                | OrderStatusKind::PendingSubmit
                | OrderStatusKind::Filled => {
                    return PlacementOutcome::Accepted {
                        filled: status.filled,
                    };
                }
                // Placed and ended at once: not a refusal (see `PlacementOutcome::Cancelled`).
                OrderStatusKind::Cancelled => return PlacementOutcome::Cancelled(status),
                OrderStatusKind::Inactive => {
                    return PlacementOutcome::Rejected(status.status.to_string());
                }
                // Transitional cancel states: a cancellation was already requested
                // (e.g. a fast cancel racing the placement ack), but the order was
                // submitted — we have a placement subscription — and is still live.
                // `ApiCancelled` always precedes a confirmed `Cancelled`; both it
                // and `PendingCancel` resolve to a terminal status on the account
                // stream, which is authoritative. Report accepted so the order-id
                // mapping is retained and the stream's terminal/execution/commission
                // events are captured (treating these as a rejection would remove
                // the mapping and drop those events).
                OrderStatusKind::ApiCancelled | OrderStatusKind::PendingCancel => {
                    return PlacementOutcome::Accepted {
                        filled: status.filled,
                    };
                }
                // Pre-transmission state: ibapi has not yet sent the order to IB
                // (e.g. awaiting a security-definition lookup). This is not a
                // placement decision — keep waiting for a definitive status. The
                // `PLACEMENT_STATUS_TIMEOUT` backstop yields `NoStatus` if none
                // arrives.
                OrderStatusKind::ApiPending => {}
                // TWS reported a status ibapi does not model. The order exists
                // — TWS is reporting on it — but neither we nor ibapi can
                // classify it: `is_active()` and `is_terminal()` are both false
                // for this variant. Report it live-but-indeterminate, which
                // retains the order-id mapping so the account stream can
                // resolve the real state.
                //
                // Deliberately NOT falling through to the `PLACEMENT_STATUS_TIMEOUT`
                // backstop the way `ApiPending` does: that yields `NoStatus`,
                // and on the bracket path `NoStatus` cancels all three legs —
                // a destructive response to a status we merely failed to
                // recognise.
                OrderStatusKind::Unknown(ref raw) => {
                    warn!(
                        ib_order_id = status.order_id,
                        status = raw.as_str(),
                        "unmodelled IBKR order status during placement; \
                         treating as live, account stream is authoritative"
                    );
                    return PlacementOutcome::HeldPending(format!(
                        "unmodelled order status: {raw}"
                    ));
                }
            }
        }
        // Non-status events (OpenOrder, ExecutionData, CommissionAndFeesReport): keep
        // waiting for the OrderStatus.
    }

    PlacementOutcome::NoStatus
}

/// Interactive Brokers execution client.
///
/// # Clone Behavior
///
/// Cloning creates a shallow copy with shared `Arc` references to the underlying
/// IB connection, contract registry, order ID map, and execution buffer. All clones
/// share the same TWS/Gateway connection and state.
#[derive(Clone)]
pub struct IbkrClient {
    config: Arc<IbkrConfig>,
    client: Arc<Client>,
    contracts: ContractRegistry,
    order_ids: OrderIdMap,
    pending_cancels: PendingCancels,
    execution_buffer: ExecutionBuffer,
    next_order_id: Arc<Mutex<i32>>,
    /// The orders this client has seen live and not yet seen end, for the account stream's check
    /// of how they ended while it was disconnected.
    known_live: SharedKnownLiveOrders,
    /// Held across each read of IB's open-order and completed-order listings (see
    /// [`ListingLock`]).
    listings: ListingLock,
    /// The completions taken as an earlier order's under a reused client order id, each warned
    /// about once.
    earlier_completions: ended_orders::EarlierCompletions,
    /// The gateway's time zone from the connection handshake: see
    /// [`session_zone`](Self::session_zone).
    session_zone: Option<TimeZone>,
    /// Stamps the order reports this client times itself: statuses, placement and cancel answers,
    /// and open-order listings (see [`OrderClock`]). An ended order is reported on the time IB
    /// gives for its completion, when it gives one.
    clock: OrderClock,
}

impl std::fmt::Debug for IbkrClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IbkrClient")
            .field("config", &self.config)
            .field("contracts_count", &self.contracts.len())
            .field("pending_orders", &self.order_ids.len())
            .finish()
    }
}

impl IbkrClient {
    /// Connect to TWS/Gateway and register every contract in [`IbkrConfig::contracts`]
    /// (sync, blocking).
    ///
    /// Each contract is built from its config, resolved as
    /// [`resolve_contract`](Self::resolve_contract) does and registered as
    /// [`register_contract`](Self::register_contract) does. If any of them fails, the
    /// connection is dropped and [`IbkrConnectError::Contracts`] lists every contract that
    /// failed, not just the first, so that a client never starts without a contract its caller
    /// configured. To connect anyway and get the failures back, use
    /// [`connect_sync_lenient`](Self::connect_sync_lenient).
    ///
    /// The library does not retry. If every contract in [`IbkrConnectError::Contracts`] has a
    /// [`reason`](SkippedContract::reason) that [`is_transient`](ContractSkipReason::is_transient),
    /// connecting again may succeed. Otherwise fix the config, or connect with
    /// [`connect_sync_lenient`](Self::connect_sync_lenient).
    ///
    /// # Errors
    ///
    /// - [`IbkrConnectError::ClientIdInUse`] if TWS/Gateway refuses
    ///   [`IbkrConfig::client_id`] because another connection holds it.
    /// - [`IbkrConnectError::Connect`] if TWS/Gateway cannot be reached or refuses the
    ///   connection for another reason.
    /// - [`IbkrConnectError::Contracts`] if any configured contract cannot be registered.
    pub fn connect_sync(config: IbkrConfig) -> Result<Self, IbkrConnectError> {
        let ConnectOutcome { client, skipped } = Self::connect_inner(config)?;
        if skipped.is_empty() {
            Ok(client)
        } else {
            // Dropping the only `ibapi` client closes the connection, freeing the client ID.
            drop(client);
            Err(IbkrConnectError::Contracts(skipped))
        }
    }

    /// Connect to TWS/Gateway as [`connect_sync`](Self::connect_sync) does, but without each
    /// configured contract that cannot be registered, returning those in
    /// [`ConnectOutcome::skipped`].
    ///
    /// Orders for a skipped contract's instrument, and reads filtered to it, are refused as for
    /// any unregistered instrument, so check `skipped`. To retry one, call
    /// [`resolve_contract`](Self::resolve_contract) and then
    /// [`register_contract`](Self::register_contract) on the connected client.
    ///
    /// Blocking, like [`connect_sync`](Self::connect_sync): it waits for the connection and for
    /// one contract details request per configured contract, each of which can take up to 10
    /// seconds if IB stops answering. From async code, call it inside
    /// `tokio::task::spawn_blocking`.
    ///
    /// # Errors
    ///
    /// - [`IbkrConnectError::ClientIdInUse`] if TWS/Gateway refuses
    ///   [`IbkrConfig::client_id`] because another connection holds it.
    /// - [`IbkrConnectError::Connect`] if TWS/Gateway cannot be reached or refuses the
    ///   connection for another reason.
    ///
    /// Never [`IbkrConnectError::Contracts`]: a contract that cannot be registered is in
    /// [`ConnectOutcome::skipped`] instead.
    pub fn connect_sync_lenient(config: IbkrConfig) -> Result<ConnectOutcome, IbkrConnectError> {
        Self::connect_inner(config)
    }

    /// Connect, then register each configured contract, collecting the ones that fail.
    fn connect_inner(config: IbkrConfig) -> Result<ConnectOutcome, IbkrConnectError> {
        let url = format!("{}:{}", config.host, config.port);
        info!(url = %url, client_id = config.client_id, "Connecting to IB");

        let client = connect::open(&config).map_err(connect::connect_error)?;

        let next_id = client.next_order_id();
        let session_zone = execution::session_zone(&client);

        let contracts = ContractRegistry::new();
        let skipped = connect::register_configured(&config.contracts, &contracts, |contract| {
            resolve_contract_blocking(&client, contract)
        });

        info!(
            contracts = contracts.len(),
            skipped = skipped.len(),
            next_order_id = next_id,
            "Connected to IB"
        );

        let client = Self {
            config: Arc::new(config),
            client: Arc::new(client),
            contracts,
            order_ids: OrderIdMap::new(),
            pending_cancels: PendingCancels::new(),
            execution_buffer: ExecutionBuffer::new(),
            next_order_id: Arc::new(Mutex::new(next_id)),
            known_live: KnownLiveOrders::shared(ExchangeId::Ibkr),
            listings: ListingLock::default(),
            earlier_completions: ended_orders::EarlierCompletions::new(),
            session_zone,
            clock: OrderClock::default(),
        };
        Ok(ConnectOutcome { client, skipped })
    }

    /// Which API clients' executions this client reports.
    fn execution_scope(&self) -> ExecutionScope {
        ExecutionScope {
            api_client_id: self.client.client_id(),
            other_clients: self.config.other_clients_fills,
        }
    }

    /// Get the next order ID and increment the counter.
    fn allocate_order_id(&self) -> i32 {
        self.allocate_order_id_range(1)
    }

    /// Allocate a contiguous range of order IDs atomically.
    ///
    /// Returns the first ID in the range. Caller uses `base`, `base+1`, ..., `base+(count-1)`.
    ///
    /// This is essential for bracket orders which require consecutive IDs (parent=N,
    /// take_profit=N+1, stop_loss=N+2). A single lock acquisition ensures no other
    /// concurrent `open_order` call can grab an ID in the middle of the range.
    ///
    /// # Panics
    ///
    /// Panics if `count` exceeds `i32::MAX`, or if the resulting range would overflow `i32::MAX`.
    #[allow(clippy::expect_used)] // Panic is correct: i32::MAX orders means system is broken
    fn allocate_order_id_range(&self, count: u32) -> i32 {
        let count_i32: i32 = count.try_into().expect("count exceeds i32::MAX");
        let mut id = self.next_order_id.lock();
        let base = *id;
        *id = id
            .checked_add(count_i32)
            .expect("order ID overflow: i32::MAX exceeded");
        base
    }

    /// Resolve a contract description through IB's contract details, on this client's
    /// connection, into the one IB contract it matches.
    ///
    /// A contract built locally, such as `stock_contract("AAPL", "SMART", "USD")`, has no IB
    /// contract id until it is resolved, and [`register_contract`](Self::register_contract)
    /// refuses it. Resolve it here first:
    ///
    /// ```no_run
    /// # async fn example(client: rustrade_execution::client::ibkr::IbkrClient)
    /// # -> Result<(), Box<dyn std::error::Error>> {
    /// use rustrade_execution::client::ibkr::contract::stock_contract;
    ///
    /// let aapl = client
    ///     .resolve_contract(&stock_contract("AAPL", "SMART", "USD"))
    ///     .await?;
    /// client.register_contract("AAPL".into(), aapl)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`ResolveContractError::is_transient`] tells the failures worth retrying from the rest.
    ///
    /// - [`ResolveContractError::NoMatch`] when no IB contract matches the description.
    /// - [`ResolveContractError::Ambiguous`] when several do. Narrow the description, or pick
    ///   one of the matches it carries.
    /// - [`ResolveContractError::Refused`] when IB answers the request with another error, such
    ///   as a description it cannot validate. The same request is usually refused again; tell the
    ///   errors worth retrying apart by IB's `code`.
    /// - [`ResolveContractError::Connectivity`] when the connection drops
    ///   ([`ConnectivityError::Socket`]) or IB sends nothing for 10 s before finishing its answer
    ///   ([`ConnectivityError::Timeout`]). Transient: retry once `ibapi` has reconnected.
    /// - [`ResolveContractError::Failed`] when the request cannot be made or read for any other
    ///   reason, such as a client that has shut down or given up reconnecting.
    pub async fn resolve_contract(
        &self,
        contract: &ibapi::contracts::Contract,
    ) -> Result<ibapi::contracts::Contract, ResolveContractError> {
        let client = Arc::clone(&self.client);
        let contract = contract.clone();
        tokio::task::spawn_blocking(move || resolve_contract_blocking(&client, &contract))
            .await
            .map_err(|e| ResolveContractError::Failed(format!("task join: {e}")))?
    }

    /// Register a contract IB has resolved for an instrument, so that orders can be placed on
    /// it and everything IB reports for it (fills, order listings, positions) is attributed to
    /// `name`.
    ///
    /// Resolve the contract first with [`resolve_contract`](Self::resolve_contract), or list it
    /// in [`IbkrConfig::contracts`] for [`connect_sync`](Self::connect_sync) to resolve.
    ///
    /// Registering a name again replaces its contract. If the new contract has another id, the
    /// earlier id is freed: anything IB still reports under it, such as a late fill of an order
    /// placed on the earlier contract, is no longer attributed to `name`, so let such orders end
    /// before registering a name's new contract.
    ///
    /// # Errors
    ///
    /// Leaves the registry unchanged and returns:
    /// - [`ContractRegistryError::Unresolved`] when the contract has no IB contract id. IB
    ///   reports everything about a contract by that id, so without it the orders would fill
    ///   with no fill ever reported.
    /// - [`ContractRegistryError::ContractIdTaken`] when the contract is already registered
    ///   under another name.
    pub fn register_contract(
        &self,
        name: InstrumentNameExchange,
        contract: ibapi::contracts::Contract,
    ) -> Result<(), ContractRegistryError> {
        self.contracts.register(name, contract)
    }

    /// Get the contract registry.
    pub fn contract_registry(&self) -> &ContractRegistry {
        &self.contracts
    }

    /// The gateway's time zone, from the connection handshake, in which an execution's or a
    /// completed order's time that names no zone is read (see [`parse_ib_timestamp`]), and a
    /// listed order's good-till-date that names none.
    ///
    /// `None` when the gateway's zone name is not one `ibapi` recognises, which it warns of at
    /// connect, or not a tz database name: such a time is then not read, and a fill with one is
    /// stamped with this host's time ([`TimeSource::Host`](crate::trade::TimeSource::Host)). Such
    /// a good-till-date is read as UTC, with a `warn!`, so that its order can still be listed.
    pub fn session_zone(&self) -> Option<&TimeZone> {
        self.session_zone.as_ref()
    }

    /// Get the number of pending executions awaiting commission reports.
    ///
    /// Useful for monitoring whether commission reports are being received.
    /// A growing count may indicate IB connection issues or delayed reports.
    pub fn pending_execution_count(&self) -> usize {
        self.execution_buffer.pending_count()
    }

    /// Clear stale executions older than the given duration.
    ///
    /// Returns the number of cleared entries.
    ///
    /// Call this periodically to prevent unbounded memory growth if commission
    /// reports are delayed or lost. A reasonable interval is 5-10 minutes with
    /// a max_age of 1 hour.
    pub fn clear_stale_executions(&self, max_age: std::time::Duration) -> usize {
        self.execution_buffer.clear_stale(max_age)
    }

    /// Clear order ID mappings older than the given duration.
    ///
    /// Returns the number of cleared entries.
    ///
    /// # Why This Is Needed
    ///
    /// IB does not guarantee event ordering between `OrderStatus("Filled")` and
    /// `ExecutionData`/`CommissionAndFeesReport`. For fast-filling orders (especially
    /// market orders), execution data may arrive AFTER the filled status — or
    /// the filled status may not arrive at all. So a `Filled` status frees the
    /// order's client order id but keeps its IB order ID's entry, and an order
    /// whose terminal status never arrives keeps both: its id cannot name a new
    /// order (see `open_order`'s "Client order ids") until this clears it.
    ///
    /// Call this periodically alongside `clear_stale_executions()`. A reasonable
    /// interval is 5-10 minutes with a max_age of 1 hour. An order still working
    /// past `max_age` is cleared too, and its id freed.
    pub fn clear_stale_order_ids(&self, max_age: std::time::Duration) -> usize {
        self.order_ids.clear_stale(max_age)
    }

    /// Clear pending cancel entries older than the given duration.
    ///
    /// Returns the number of cleared entries.
    ///
    /// Pending cancels are tracked to differentiate user-initiated cancellation
    /// from time-based expiration. If a cancel request is submitted but the order
    /// never receives terminal status (e.g., network disconnect), the entry would
    /// remain indefinitely. Call this alongside other stale cleanup methods.
    pub fn clear_stale_pending_cancels(&self, max_age: std::time::Duration) -> usize {
        self.pending_cancels.clear_stale(max_age)
    }

    /// Disconnect from IB Gateway.
    ///
    /// Shuts the `ibapi` client down for every clone sharing it: requests in flight fail, any
    /// active `account_stream()` ends with `StreamTerminated`, and later requests are refused.
    ///
    /// # Client ID release
    ///
    /// This closes the TCP connection, even while other clones of this client ([`IbkrClient`]
    /// implements [`Clone`] and shares one connection) or their subscriptions are still alive.
    /// TWS/Gateway frees the API client ID once it has processed the close, which can take a
    /// moment: [`connect_sync`](Self::connect_sync) under the same ID right after this call may
    /// fail with [`IbkrConnectError::ClientIdInUse`] (IB error 326), and succeeds on a retry. The
    /// clones need not be dropped first. A clone that outlives the call is shut down, not
    /// reconnected.
    ///
    /// This is idempotent — calling it multiple times is safe.
    pub fn disconnect(&self) {
        debug!("Disconnecting IbkrClient");
        self.client.disconnect();
    }

    /// [`login_accounts`], off the async runtime.
    async fn login_accounts(&self) -> Result<Vec<AccountId>, UnindexedClientError> {
        let client = self.client.clone();
        tokio::task::spawn_blocking(move || login_accounts(&client))
            .await
            .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))?
    }

    /// The balances of `accounts` in `assets`, or in every currency when that is empty:
    /// [`read_balances`], off the async runtime.
    ///
    /// Account updates rather than the account summary: IB allows a connection two summary
    /// requests, and does not act on the cancel `ibapi` sends for one, so a third read on a
    /// connection would fail (error 322). It does act on the cancel of these, which `ibapi` sends
    /// when the subscription drops.
    async fn balances_of(
        &self,
        accounts: Vec<AccountId>,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let client = self.client.clone();
        let mut balances = tokio::task::spawn_blocking(move || {
            read_balances(
                &accounts,
                LISTING_STALL_TIMEOUT,
                || client.is_connected(),
                |what, account, ledger_only| {
                    let subscription = client
                        .account_updates_multi(ledger_only)
                        .account(account.clone())
                        .subscribe()
                        .map_err(|e| read_error(what, e))?;
                    Ok(move |timeout| subscription.next_timeout(timeout))
                },
            )
        })
        .await
        .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))??;
        balances.retain(|balance| is_requested(assets, &balance.asset));
        Ok(balances)
    }

    /// Place a bracket order (entry + take-profit + stop-loss) with OCA linking.
    ///
    /// A bracket order consists of three linked orders:
    /// 1. **Entry**: Limit order to enter the position
    /// 2. **Take Profit**: Limit order to exit at profit target (OCA-linked to SL)
    /// 3. **Stop Loss**: Stop order to exit at loss limit (OCA-linked to TP)
    ///
    /// # OCA (One-Cancels-All) Behavior
    ///
    /// When either exit order fills, IB automatically cancels the other. This
    /// prevents the dangerous scenario where take-profit fills but stop-loss
    /// remains open, potentially opening an unintended opposing position.
    ///
    /// # Failure Semantics
    ///
    /// If any leg is rejected by IB (e.g., insufficient margin, invalid price),
    /// or cannot be sent, this method cancels every leg already sent and
    /// returns the legs as `Inactive`, except for legs of unknown fate (below).
    /// A leg whose send failed is cancelled too, unless `ibapi` refused it before
    /// writing anything: a send the connection's drop cut off may have reached
    /// TWS. A bracket whose parent `ibapi` refused unwritten while it reconnects
    /// fails with [`OrderError::NotPlaced`], as a single open does.
    ///
    /// The same all-legs cancellation applies if any leg fails to report a
    /// status within the placement timeout, or the transport drops while
    /// waiting (an unknown/no-status outcome): leaving part of a bracket
    /// working while the rest is in an unknown state is unsafe, so every leg is
    /// cancelled and an error is returned.
    ///
    /// A bracket whose time in force is `ImmediateOrCancel`, `FillOrKill` or `AtClose` is refused
    /// before anything is sent, every leg `Inactive` with
    /// [`OrderError::UnsupportedTimeInForce`]: all three legs share the time in force, so an
    /// immediate bracket's exits would end as soon as the entry filled.
    ///
    /// If any leg's client order id (the parent's, or the `_tp`/`_sl` id
    /// derived from it) is held by a live order, nothing is sent and every leg
    /// comes back `Inactive` with [`ApiError::DuplicateClientOrderId`]; the live
    /// order is unaffected. See `ExecutionClient::open_order`'s "Client order
    /// ids" for when an id is held.
    ///
    /// # Legs of Unknown Fate
    ///
    /// Cancelling does not settle a leg whose fate is unknown: a leg that reported no status, or
    /// whose rollback cancel could not be sent (ibapi refuses sends while its transport is down),
    /// may still be live or held at TWS. That includes a leg whose own send the drop cut off: its
    /// cancel is usually refused too, as the transport is still down, so it comes back `Open`
    /// though TWS may never have received it. Such a leg comes back `Open` with zero fill and keeps
    /// its order-id mapping, as a no-status single order does, so the account stream can report how
    /// it ends. The other legs come back `Inactive` with the error. A leg IB rejected is settled
    /// even if its cancel was refused. So a failed bracket can return a mix of `Open` and
    /// `Inactive` legs, and every leg can be `Open` when none reported a status: an all-`Open`
    /// result is then indistinguishable from success, and the failure shows only in the log and on
    /// the account stream. Treat an `Open` leg as working until the account stream or
    /// [`ExecutionClient::fetch_open_orders`] says otherwise.
    ///
    /// # Cancellation Safety
    ///
    /// This future registers order ID mappings before submitting to IB. If
    /// cancelled mid-flight, orders may still be submitted and mappings will
    /// leak. Avoid cancelling this future; use IB's native order timeout via
    /// `TimeInForce` if timeout behavior is needed.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let request = BracketOrderRequest {
    ///     instrument: "AAPL".into(),
    ///     strategy: StrategyId::new("my-strategy"),
    ///     parent_cid: ClientOrderId::new("bracket-001"),
    ///     side: Side::Buy,
    ///     quantity: dec!(100),
    ///     entry_price: dec!(150.00),
    ///     take_profit_price: dec!(160.00),  // +$10 profit target
    ///     stop_loss_price: dec!(145.00),    // -$5 stop loss
    ///     time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
    /// };
    /// let result = client.open_bracket_order(request).await;
    /// ```
    pub async fn open_bracket_order(&self, request: BracketOrderRequest) -> BracketOrderResult {
        let instrument = request.instrument.clone();

        // Look up contract
        let contract = match self.contracts.get_contract(&instrument) {
            Some(c) => c,
            None => {
                return make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::InstrumentInvalid(
                        instrument,
                        "contract not registered".to_string(),
                    )),
                );
            }
        };

        // Convert quantity to f64
        let quantity: f64 = match request.quantity.try_into() {
            Ok(q) => q,
            Err(_) => {
                return make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::OrderRejected(format!(
                        "quantity {} exceeds f64 range",
                        request.quantity
                    ))),
                );
            }
        };

        // Convert prices to f64
        let entry_price: f64 = match request.entry_price.try_into() {
            Ok(p) => p,
            Err(_) => {
                return make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::OrderRejected(format!(
                        "entry_price {} exceeds f64 range",
                        request.entry_price
                    ))),
                );
            }
        };
        let tp_price: f64 = match request.take_profit_price.try_into() {
            Ok(p) => p,
            Err(_) => {
                return make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::OrderRejected(format!(
                        "take_profit_price {} exceeds f64 range",
                        request.take_profit_price
                    ))),
                );
            }
        };
        let sl_price: f64 = match request.stop_loss_price.try_into() {
            Ok(p) => p,
            Err(_) => {
                return make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::OrderRejected(format!(
                        "stop_loss_price {} exceeds f64 range",
                        request.stop_loss_price
                    ))),
                );
            }
        };

        // Validate time_in_force and convert to IB wire format
        let ib_tif = match bracket_time_in_force(&request.time_in_force) {
            Ok(tif) => tif,
            Err(error) => return make_all_inactive_bracket(&request, error),
        };

        // Allocate 3 consecutive order IDs atomically
        let parent_ib_id = self.allocate_order_id_range(3);
        let tp_ib_id = parent_ib_id + 1;
        let sl_ib_id = parent_ib_id + 2;

        // Build bracket orders with OCA linking
        let action = side_to_action(request.side);
        // Nothing has been sent yet, so on an error the three allocated IDs are simply skipped.
        let mut ib_orders = match build_ib_bracket_with_oca(
            parent_ib_id,
            action,
            quantity,
            entry_price,
            tp_price,
            sl_price,
            ib_tif,
        ) {
            Ok(orders) => orders,
            Err(e) => {
                return make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::OrderRejected(e.to_string())),
                );
            }
        };

        // Generate client order IDs for children
        let parent_cid = request.parent_cid.clone();
        let (tp_cid, sl_cid) = derive_child_cids(&parent_cid);
        // Each leg carries its own client order id as its order reference.
        for (ib_order, cid) in ib_orders.iter_mut().zip([&parent_cid, &tp_cid, &sl_cid]) {
            match order::order_ref(cid) {
                Ok(order_ref) => ib_order.order_ref = order_ref,
                Err(e) => {
                    return make_all_inactive_bracket(
                        &request,
                        OrderError::Rejected(ApiError::OrderRejected(e.to_string())),
                    );
                }
            }
        }

        // Determine opposite side for exit orders
        let exit_side = match request.side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        };

        // Register order contexts for all three legs
        let parent_ctx = OrderContext {
            instrument: instrument.clone(),
            side: request.side,
            price: Some(request.entry_price),
            quantity: request.quantity,
            kind: OrderKind::Limit,
            time_in_force: request.time_in_force,
            algo: IbAlgoFields::default(),
        };
        let tp_ctx = OrderContext {
            instrument: instrument.clone(),
            side: exit_side,
            price: Some(request.take_profit_price),
            quantity: request.quantity,
            kind: OrderKind::Limit,
            time_in_force: request.time_in_force,
            algo: IbAlgoFields::default(),
        };
        let sl_ctx = OrderContext {
            instrument: instrument.clone(),
            side: exit_side,
            price: None, // Stop orders don't have a limit price
            quantity: request.quantity,
            kind: OrderKind::Stop {
                trigger_price: request.stop_loss_price,
            },
            time_in_force: request.time_in_force,
            algo: IbAlgoFields::default(),
        };

        // All three or none, before anything is sent: a leg under an id a live order holds would
        // take that order's mapping. On a refusal the three allocated IDs are simply skipped.
        if let Err(in_use) = self.order_ids.register_all([
            (parent_cid.clone(), parent_ib_id, parent_ctx),
            (tp_cid.clone(), tp_ib_id, tp_ctx),
            (sl_cid.clone(), sl_ib_id, sl_ctx),
        ]) {
            return make_all_inactive_bracket(
                &request,
                OrderError::Rejected(ApiError::DuplicateClientOrderId(in_use.to_string())),
            );
        }
        {
            let mut known = self.known_live.lock();
            for cid in [&parent_cid, &tp_cid, &sl_cid] {
                known.placing(cid);
            }
        }

        // Place all three orders in spawn_blocking
        let client = self.client.clone();
        let result = tokio::task::spawn_blocking(move || {
            // Roll back legs already sent. Returns the ids whose cancel could not
            // be sent, and a suffix for the error message naming them. A refused
            // cancel must not vanish: ibapi refuses sends while the transport is
            // down, and the leg it names may then be live at TWS.
            let rollback = |ids: &[i32]| -> (Vec<i32>, String) {
                let failed: Vec<(i32, ibapi::Error)> = ids
                    .iter()
                    .filter_map(|&id| {
                        let e = client.cancel_order(id).err()?;
                        error!(order_id = id, error = %e, "bracket rollback cancel failed; leg may be live");
                        Some((id, e))
                    })
                    .collect();
                if failed.is_empty() {
                    return (Vec::new(), String::new());
                }
                let named: Vec<String> = failed.iter().map(|(id, e)| format!("{id} ({e})")).collect();
                let suffix = format!(
                    "; rollback cancel failed for order ids {}, which may be live",
                    named.join(", ")
                );
                (failed.into_iter().map(|(id, _)| id).collect(), suffix)
            };

            // A leg's send failed after the legs in `sent` were written: roll them back,
            // with the failing leg too unless ibapi refused it before writing it (see
            // `legs_to_roll_back`). A leg whose cancel was refused may be held at TWS, so
            // it is unresolved.
            let leg_send_failure = |e: &ibapi::Error, message: String, sent: &[i32], failing: i32| {
                let (cancel_failed, rollback) = rollback(&legs_to_roll_back(e, sent, failing));
                BracketFailure {
                    error: leg_send_error(e, message, &rollback),
                    unresolved: cancel_failed,
                }
            };

            // Place parent (transmit=false, held until SL is sent)
            let parent_sub = match client.place_order(parent_ib_id, &contract, &ib_orders[0]) {
                Ok(s) => s,
                Err(e) => {
                    return Err(parent_send_failure(&e, |e, message| {
                        leg_send_failure(e, message, &[], parent_ib_id)
                    }));
                }
            };

            // Place take-profit (transmit=false)
            let tp_sub = match client.place_order(tp_ib_id, &contract, &ib_orders[1]) {
                Ok(s) => s,
                Err(e) => {
                    return Err(leg_send_failure(
                        &e,
                        format!("take_profit order failed: {e}"),
                        &[parent_ib_id],
                        tp_ib_id,
                    ));
                }
            };

            // Place stop-loss (transmit=true, triggers all)
            let sl_sub = match client.place_order(sl_ib_id, &contract, &ib_orders[2]) {
                Ok(s) => s,
                Err(e) => {
                    return Err(leg_send_failure(
                        &e,
                        format!("stop_loss order failed: {e}"),
                        &[parent_ib_id, tp_ib_id],
                        sl_ib_id,
                    ));
                }
            };

            // Await the first status from each subscription. A held leg
            // (informational notice, e.g. 399 or 404) is treated as live with an
            // unknown fill (0.0) — the order is working, not rejected. `None`
            // means the subscription closed/timed out without a terminal status.
            let leg_status = |outcome: PlacementOutcome, leg: &str| match outcome {
                PlacementOutcome::Accepted { filled } => Some(Ok(filled)),
                PlacementOutcome::HeldPending(notice) => {
                    warn!(leg, %notice, "bracket leg held/pending; tracking via stream");
                    Some(Ok(0.0))
                }
                // A leg IB ended at once fails the bracket, as a refused one does: the bracket
                // is placed whole or rolled back.
                PlacementOutcome::Cancelled(status) => Some(Err(status.status.to_string())),
                PlacementOutcome::Rejected(reason) => Some(Err(reason)),
                PlacementOutcome::NoStatus => None,
            };

            let parent_status = leg_status(
                await_order_placement(parent_sub.timeout_iter_data(PLACEMENT_STATUS_TIMEOUT)),
                "parent",
            );
            let tp_status = leg_status(
                await_order_placement(tp_sub.timeout_iter_data(PLACEMENT_STATUS_TIMEOUT)),
                "take_profit",
            );
            let sl_status = leg_status(
                await_order_placement(sl_sub.timeout_iter_data(PLACEMENT_STATUS_TIMEOUT)),
                "stop_loss",
            );

            // Verify all three legs reported a successful status. A `None` here
            // means the subscription closed without producing a recognised event
            // — surface that as an error rather than silently treating it as
            // success. Any error or missing status cancels all legs.
            match (parent_status, tp_status, sl_status) {
                (Some(Ok(parent)), Some(Ok(tp)), Some(Ok(sl))) => Ok((parent, tp, sl)),
                (parent, tp, sl) => {
                    let (cancel_failed, rollback) = rollback(&[parent_ib_id, tp_ib_id, sl_ib_id]);
                    let unresolved = unresolved_legs(
                        [(parent_ib_id, &parent), (tp_ib_id, &tp), (sl_ib_id, &sl)],
                        &cancel_failed,
                    );
                    let show = |status: Option<Result<f64, String>>| match status {
                        Some(status) => format!("{status:?}"),
                        None => "no status (timed out or transport lost)".to_string(),
                    };
                    Err(BracketFailure {
                        error: OrderError::Rejected(ApiError::OrderRejected(format!(
                            "bracket order failed: parent={}, tp={}, sl={}{rollback}",
                            show(parent),
                            show(tp),
                            show(sl)
                        ))),
                        unresolved,
                    })
                }
            }
        })
        .await;

        // Recorded only once sent, as for a single order.
        let result = match result {
            Ok(Ok((parent_filled, tp_filled, sl_filled))) => {
                let now = self.clock.now();
                let parent_filled_dec = parse_decimal_or_warn(parent_filled, "parent.filled");
                let tp_filled_dec = parse_decimal_or_warn(tp_filled, "tp.filled");
                let sl_filled_dec = parse_decimal_or_warn(sl_filled, "sl.filled");

                BracketOrderResult {
                    parent: Order {
                        key: OrderKey {
                            exchange: ExchangeId::Ibkr,
                            instrument: instrument.clone(),
                            strategy: request.strategy.clone(),
                            cid: parent_cid,
                        },
                        side: request.side,
                        price: Some(request.entry_price),
                        quantity: request.quantity,
                        kind: OrderKind::Limit,
                        time_in_force: request.time_in_force,
                        state: OrderState::active(Open::new(
                            VenueOrderId::Assigned(OrderId::new(format_smolstr!(
                                "{}",
                                parent_ib_id
                            ))),
                            now,
                            parent_filled_dec,
                        )),
                    },
                    take_profit: Order {
                        key: OrderKey {
                            exchange: ExchangeId::Ibkr,
                            instrument: instrument.clone(),
                            strategy: request.strategy.clone(),
                            cid: tp_cid,
                        },
                        side: exit_side,
                        price: Some(request.take_profit_price),
                        quantity: request.quantity,
                        kind: OrderKind::Limit,
                        time_in_force: request.time_in_force,
                        state: OrderState::active(Open::new(
                            VenueOrderId::Assigned(OrderId::new(format_smolstr!("{}", tp_ib_id))),
                            now,
                            tp_filled_dec,
                        )),
                    },
                    stop_loss: Order {
                        key: OrderKey {
                            exchange: ExchangeId::Ibkr,
                            instrument: instrument.clone(),
                            strategy: request.strategy.clone(),
                            cid: sl_cid,
                        },
                        side: exit_side,
                        price: None, // Stop orders don't have a limit price
                        quantity: request.quantity,
                        kind: OrderKind::Stop {
                            trigger_price: request.stop_loss_price,
                        },
                        time_in_force: request.time_in_force,
                        state: OrderState::active(Open::new(
                            VenueOrderId::Assigned(OrderId::new(format_smolstr!("{}", sl_ib_id))),
                            now,
                            sl_filled_dec,
                        )),
                    },
                }
            }
            Ok(Err(failure)) => failed_bracket(
                &request,
                [parent_ib_id, tp_ib_id, sl_ib_id],
                failure,
                &self.order_ids,
                self.clock.now(),
            ),
            Err(join_err) => {
                // The placement task panicked, and which legs it sent was lost
                // with it. Unlike `failed_bracket`, all three are released: a
                // leg it did send is then untracked, but keeping unsent legs
                // Open would report orders that do not exist.
                self.order_ids.remove_by_ib_id(parent_ib_id);
                self.order_ids.remove_by_ib_id(tp_ib_id);
                self.order_ids.remove_by_ib_id(sl_ib_id);

                make_all_inactive_bracket(
                    &request,
                    OrderError::Rejected(ApiError::OrderRejected(format!(
                        "task join error: {join_err}"
                    ))),
                )
            }
        };
        let mut known = self.known_live.lock();
        for leg in [&result.parent, &result.take_profit, &result.stop_loss] {
            known.placed(&leg.key, leg.quantity, leg.kind, &leg.state);
        }
        drop(known);
        result
    }
}

/// Derive bracket child CIDs from the parent CID.
///
/// Convention: `{parent}_tp` for take-profit, `{parent}_sl` for stop-loss.
/// All bracket call sites must use this helper to keep the naming consistent.
fn derive_child_cids(parent_cid: &ClientOrderId) -> (ClientOrderId, ClientOrderId) {
    (
        ClientOrderId::new(format_smolstr!("{}_tp", parent_cid.0)),
        ClientOrderId::new(format_smolstr!("{}_sl", parent_cid.0)),
    )
}

/// A failed bracket placement: the error each settled leg carries, and the legs
/// whose fate at TWS is unknown.
struct BracketFailure {
    error: OrderError<AssetNameExchange, InstrumentNameExchange>,
    /// IB order ids of legs that may be live at TWS: no placement status
    /// arrived for them, or their rollback cancel could not be sent.
    unresolved: Vec<i32>,
}

/// The failure of a bracket whose parent's send failed with `e`, before any other leg was sent.
///
/// If `ibapi` refused the parent before writing it ([`ibapi::Error::is_unsent`]), nothing reached
/// TWS: the bracket was not placed, as a single open refused so is not ([`open_send_error`]).
/// Otherwise the parent may have reached TWS, so `rolled_back` cancels it and classifies the
/// failure, given `e` and the message.
fn parent_send_failure(
    e: &ibapi::Error,
    rolled_back: impl FnOnce(&ibapi::Error, String) -> BracketFailure,
) -> BracketFailure {
    let message = format!("parent order failed: {e}");
    if e.is_unsent() {
        BracketFailure {
            error: open_send_error(e, message),
            unresolved: Vec::new(),
        }
    } else {
        rolled_back(e, message)
    }
}

/// The legs of a bracket that failed after all three were sent whose fate at
/// TWS is unknown: those without a placement status (`None`), and those that
/// were accepted but whose rollback cancel could not be sent.
///
/// A rejected leg (`Some(Err)`) is settled whether or not its cancel went out:
/// its terminal status was consumed by the placement subscription and will not
/// be replayed, so keeping it `Open` would leave a phantom order. An accepted
/// leg whose cancel went out is settled as being cancelled.
fn unresolved_legs<T, E>(
    legs: [(i32, &Option<Result<T, E>>); 3],
    cancel_failed: &[i32],
) -> Vec<i32> {
    legs.into_iter()
        .filter(|(id, status)| match status {
            None => true,
            Some(Ok(_)) => cancel_failed.contains(id),
            Some(Err(_)) => false,
        })
        .map(|(id, _)| id)
        .collect()
}

/// The bracket legs to cancel after the send of leg `failing` failed with `e`: the legs in `sent`,
/// written before it, and `failing` itself unless ibapi refused it before writing anything
/// ([`ibapi::Error::is_unsent`]). Any other failure, such as a `ConnectionReset` that cut the
/// write off, may have reached TWS; a stop-loss leg sent with `transmit` may even have
/// released the whole bracket.
fn legs_to_roll_back(e: &ibapi::Error, sent: &[i32], failing: i32) -> Vec<i32> {
    let mut legs = sent.to_vec();
    if !e.is_unsent() {
        legs.push(failing);
    }
    legs
}

/// Classify a bracket leg's send failure, after the legs sent before it, and the failing leg unless
/// `ibapi` refused it unwritten, were rolled back. `rollback` is the suffix naming the cancels that
/// could not be sent, empty when every cancel went out.
///
/// Retrying is only safe when every rollback cancel went out, so only then does
/// the failure keep [`send_error`]'s classification. Otherwise a leg may still
/// be held at TWS, and the failure is a non-transient rejection naming it.
fn leg_send_error(
    e: &ibapi::Error,
    message: String,
    rollback: &str,
) -> OrderError<AssetNameExchange, InstrumentNameExchange> {
    if rollback.is_empty() {
        send_error(e, message)
    } else {
        OrderError::Rejected(ApiError::OrderRejected(format!("{message}{rollback}")))
    }
}

/// Build the result of a failed bracket placement, releasing the order-id
/// mappings of its settled legs.
///
/// A leg in `failure.unresolved` comes back `Open` with zero fill and keeps its
/// mapping, as single-order placement does for an unknown outcome, so the
/// account stream can still resolve it. Every other leg was never sent, was
/// rejected, or had its cancel sent: it comes back `Inactive` with
/// `failure.error`, and its mapping is removed. An `Open` leg is stamped `now`.
fn failed_bracket(
    request: &BracketOrderRequest,
    [parent_ib_id, tp_ib_id, sl_ib_id]: [i32; 3],
    failure: BracketFailure,
    order_ids: &OrderIdMap,
    now: Timestamp,
) -> BracketOrderResult {
    let BracketFailure { error, unresolved } = failure;
    if !unresolved.is_empty() {
        warn!(
            %error,
            ?unresolved,
            "bracket placement failed with legs of unknown fate; returning them Open, tracking via stream"
        );
    }

    let mut result = make_all_inactive_bracket(request, error);
    for (leg, ib_id) in [
        (&mut result.parent, parent_ib_id),
        (&mut result.take_profit, tp_ib_id),
        (&mut result.stop_loss, sl_ib_id),
    ] {
        if unresolved.contains(&ib_id) {
            leg.state = OrderState::active(Open::new(
                VenueOrderId::Assigned(OrderId::new(format_smolstr!("{ib_id}"))),
                now,
                Decimal::ZERO,
            ));
        } else {
            order_ids.remove_by_ib_id(ib_id);
        }
    }
    result
}

/// The IB time in force every leg of a bracket of `time_in_force` is sent with, or why a bracket
/// cannot take it.
///
/// `AtClose` is refused: it makes an IB order market- or limit-on-close, which the stop-loss leg
/// cannot be. `ImmediateOrCancel` and `FillOrKill` are refused: the exits, which share the time in
/// force, would end as soon as the entry's fill releases them, so such a bracket can never stay
/// whole, and an entry IB ends at once after filling in part would be rolled back as refused.
fn bracket_time_in_force(
    time_in_force: &TimeInForce,
) -> Result<ibapi::orders::TimeInForce, OrderError<AssetNameExchange, InstrumentNameExchange>> {
    match time_in_force {
        TimeInForce::ImmediateOrCancel | TimeInForce::FillOrKill => {
            return Err(OrderError::unsupported_time_in_force(
                *time_in_force,
                "this client sends no immediate bracket: its exits share the time in force, so \
                 they would end as soon as the entry fills",
            ));
        }
        _ => {}
    }
    time_in_force_to_ib(time_in_force).map_err(|error| match error {
        OrderMappingError::AtCloseRequiresOrderTypeChange => OrderError::unsupported_time_in_force(
            *time_in_force,
            "this client sends no AtClose bracket: AtClose makes an IB order market- or \
             limit-on-close, which the stop-loss leg cannot be",
        ),
        error => error.into_order_error(*time_in_force),
    })
}

/// Helper to create a BracketOrderResult with all legs inactive (same error).
fn make_all_inactive_bracket(
    request: &BracketOrderRequest,
    error: OrderError<AssetNameExchange, InstrumentNameExchange>,
) -> BracketOrderResult {
    let exit_side = match request.side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    };

    let parent_cid = request.parent_cid.clone();
    let (tp_cid, sl_cid) = derive_child_cids(&parent_cid);

    BracketOrderResult {
        parent: Order {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: request.instrument.clone(),
                strategy: request.strategy.clone(),
                cid: parent_cid,
            },
            side: request.side,
            price: Some(request.entry_price),
            quantity: request.quantity,
            kind: OrderKind::Limit,
            time_in_force: request.time_in_force,
            state: OrderState::inactive(error.clone()),
        },
        take_profit: Order {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: request.instrument.clone(),
                strategy: request.strategy.clone(),
                cid: tp_cid,
            },
            side: exit_side,
            price: Some(request.take_profit_price),
            quantity: request.quantity,
            kind: OrderKind::Limit,
            time_in_force: request.time_in_force,
            state: OrderState::inactive(error.clone()),
        },
        stop_loss: Order {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: request.instrument.clone(),
                strategy: request.strategy.clone(),
                cid: sl_cid,
            },
            side: exit_side,
            price: None, // Stop orders don't have a limit price
            quantity: request.quantity,
            kind: OrderKind::Stop {
                trigger_price: request.stop_loss_price,
            },
            time_in_force: request.time_in_force,
            state: OrderState::inactive(error),
        },
    }
}

impl IbkrClient {
    /// This API client's open orders in `instruments` (all of them when empty), as
    /// [`fetch_open_orders`](ExecutionClient::fetch_open_orders) reads them, with what IB listed
    /// beside each. Each one named by the id it was placed with is held as live.
    async fn list_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<ListedOpenOrder>, UnindexedClientError> {
        check_instruments(&self.contracts, instruments)?;
        let client = self.client.clone();
        let contracts = self.contracts.clone();
        let order_ids = self.order_ids.clone();
        let listings = self.listings.clone();
        let clock = self.clock.clone();
        let session_zone = self.session_zone.clone();
        let instruments_filter = instruments_filter(instruments);

        let listed = tokio::task::spawn_blocking(move || {
            let listing = listings.open_orders(&client)?;
            let mut listed = open_orders_from_listing(
                listing,
                client.client_id(),
                &contracts,
                &order_ids,
                session_zone.as_ref(),
                clock.now(),
            );
            if let Some(filter) = &instruments_filter {
                listed.retain(|listed| filter.contains(&listed.instrument));
            }
            Ok::<_, UnindexedClientError>(listed)
        })
        .await
        .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))??;

        remember_listed(&self.known_live, &listed);
        Ok(listed)
    }
}

impl ExecutionClient for IbkrClient {
    const EXCHANGE: ExchangeId = ExchangeId::Ibkr;

    // Mirrors the security types `ContractConfig::to_contract` can build: `STK` and `CASH` (forex)
    // are both outright holdings and so map to `Spot`, `FUT` to `Future`, `OPT` to `Option`.
    //
    // `Cfd` is absent deliberately. IBKR does offer CFDs, but this client builds no `SecurityType`
    // for them, so a CFD instrument would fail `to_contract` with `UnrecognizedSecurityType` at
    // registration rather than trade.
    //
    // Scope: this declares which `InstrumentKind`s the client can represent AT ALL. Whether each
    // `ContractConfig` describes the instrument it is keyed to is `validate_config`'s check.
    const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant] = &[
        InstrumentKindDiscriminant::Spot,
        InstrumentKindDiscriminant::Future,
        InstrumentKindDiscriminant::Option,
    ];

    type Config = IbkrConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    /// Rejects a `ContractConfig` that [`connect_sync`](Self::connect_sync) would refuse as invalid,
    /// or whose `security_type` contradicts the kind of the instrument it is keyed to by `name`:
    /// `STK` or `CASH` for a `Spot`, `FUT` for a `Future`, `OPT` for an `Option`. Every problem
    /// found is reported, not just the first.
    ///
    /// `Spot` covers both a stock and a currency pair, so `STK` and `CASH` cannot be told apart
    /// here: either is accepted for any `Spot` instrument.
    ///
    /// An entry keyed to no instrument on this exchange, and an instrument with no entry, are both
    /// accepted: a contract can also be registered later with
    /// [`register_contract`](Self::register_contract), which this cannot see.
    fn validate_config(
        config: &Self::Config,
        instruments: &[ClientInstrument<'_>],
    ) -> Result<(), String> {
        let problems = config
            .contracts
            .iter()
            .filter_map(|contract| {
                if let Err(error) = contract.to_contract() {
                    return Some(format!("contract {:?}: {error}", contract.name));
                }
                let instrument = instruments
                    .iter()
                    .find(|instrument| instrument.name_exchange.as_ref() == contract.name)?;
                let expected = security_types_of(instrument.kind);
                if expected.is_empty() {
                    // Unreachable through `ExecutionBuilder`, which checks `SUPPORTED_KINDS` first,
                    // but a direct caller can pass any kind.
                    return Some(format!(
                        "contract {:?} is for an instrument of kind {}, which this client cannot \
                         trade",
                        contract.name, instrument.kind,
                    ));
                }
                (!expected.contains(&contract.security_type.as_str())).then(|| {
                    format!(
                        "contract {:?} names security type {:?}, but its instrument's kind is \
                         {}, which takes {}",
                        contract.name,
                        contract.security_type,
                        instrument.kind,
                        expected.join(" or "),
                    )
                })
            })
            .collect::<Vec<_>>();

        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems.join("; "))
        }
    }

    /// Create a new IBKR client by connecting to TWS/Gateway.
    ///
    /// # Blocking
    ///
    /// This method performs blocking TCP I/O and IB API handshake. If called
    /// from an async context, wrap in `tokio::task::spawn_blocking` or call
    /// from a dedicated thread.
    ///
    /// # Panics
    ///
    /// Panics if [`IbkrClient::connect_sync`] fails: when TWS/Gateway cannot be reached or
    /// refuses the connection, or when any contract in [`IbkrConfig::contracts`] cannot be
    /// registered. The `ExecutionClient` trait doesn't allow `new()` to return `Result`. Call
    /// [`IbkrClient::connect_sync`] or [`IbkrClient::connect_sync_lenient`] directly for
    /// fallible construction.
    #[track_caller]
    fn new(config: Self::Config) -> Self {
        #[allow(clippy::expect_used)] // Trait signature doesn't allow Result
        Self::connect_sync(config)
            .expect("failed to connect to IB or to register its configured contracts")
    }

    /// Fetch account snapshot: balances, and the position and open orders of each registered
    /// instrument IB reports either in.
    ///
    /// # Positions
    ///
    /// Each instrument IB reports a position or an open order of this API client's in, and that
    /// is registered (and in `instruments`, when that is not empty), gets an
    /// `InstrumentAccountSnapshot`. Its `position` is
    /// [`PositionReport::Open`], carrying:
    /// - `quantity`: IB's signed position, negative when short, in shares for a stock and in
    ///   contracts for a future or an option. `ibapi` hands it over as an `f64`, converted
    ///   with `Decimal::try_from`, which rounds to the float's precision of about 15 significant
    ///   digits (0.1 stays 0.1) rather than keeping its exact binary expansion.
    /// - `entry_price`: IB's average cost divided by the contract multiplier, so a future or an
    ///   option is quoted as its orders are priced. It includes commissions. `None` when IB sends
    ///   no average cost, or no multiplier for a contract other than a stock or a forex pair.
    /// - `time_exchange`: the time of the call, since IB does not timestamp positions.
    ///
    /// `unrealized_pnl` and the margin fields are `None`: IB's positions subscription does not
    /// carry them.
    ///
    /// A zero quantity, which IB reports for a position closed today, is
    /// [`PositionReport::Flat`]. So is each instrument in
    /// `instruments` that is registered with its contract ID but that IB did not list, provided IB
    /// marked the end of its listing (`PositionEnd`) during the read. Without that marker such
    /// instruments are left out, with a warning, since the listing may be incomplete.
    ///
    /// **Several accounts.** This client reads the positions of every account the login manages,
    /// one account at a time. When more than one account holds the same instrument, the first account to report a
    /// non-zero quantity is kept and the others are dropped with a warning; they are never summed.
    /// A consumer comparing the reported quantity with its own, as the `rustrade` engine's position
    /// drift check does, therefore compares against that one account.
    /// Which account comes first depends on the order IB lists the login's accounts in, so a
    /// caller holding the same instrument in several accounts should not rely on it.
    ///
    /// An instrument with an open order whose position the read could not establish, because IB
    /// did not mark the end of its listing, reports it
    /// [`PositionReport::Unreported`].
    ///
    /// # Orders
    ///
    /// Each instrument's `orders` are this API client's open orders in it, read as
    /// [`fetch_open_orders`](ExecutionClient::fetch_open_orders) reads them, from one listing of
    /// the account's open orders. An order this client does not track but placed under a client
    /// order id, such as one placed before a restart, is listed under that id, and tracked from
    /// then on.
    ///
    /// `orders_complete` is `true` when IB listed every open order to the end of the listing and
    /// each of the instrument's was read back under the client order id it was placed with and
    /// with its status. So it is `false` on an instrument with an order of this API client's
    /// that carries no client order id, which is listed under its IB order id: one placed by an
    /// earlier version of this client, or, for a client connected as 0, one entered in TWS. So it
    /// is too with an order whose shape this client never sends, one IB listed without its
    /// status, or one whose client order id names another order this client tracks. When the
    /// listing cannot be read, no instrument's orders are complete, with a warning, and the
    /// snapshot is still returned.
    ///
    /// # Errors
    ///
    /// As each [account read](crate::client::ibkr#account-read-errors), including its
    /// refusal of an instrument it cannot match, and as
    /// [`fetch_balances`](ExecutionClient::fetch_balances). Also
    /// [`UnindexedClientError::Internal`] if a position quantity does not convert to a `Decimal`,
    /// or if the request for the login's accounts yields none, as it does when the session ends
    /// during it.
    ///
    /// While the connection is down this fails at once, as the other account reads do. When the
    /// connection drops just as the snapshot starts, it may wait for `ibapi`'s reconnect, up to
    /// 30 seconds for the reconnect and IB's answer together: see
    /// [Account read errors](crate::client::ibkr#account-read-errors).
    ///
    /// # Known Issue: ibapi Decode Errors
    ///
    /// You may see log errors like `"error decoding message: error occurred:
    /// unexpected message: Error"`. This is an upstream ibapi limitation where
    /// IB Error messages (type 4) on subscription channels aren't properly
    /// routed — they're logged but don't affect functionality.
    ///
    /// # Timeout
    ///
    /// Each account's positions read ends at IB's end-of-listing marker. If IB sends
    /// nothing for 5 seconds before it, that account's read gives up and the next
    /// one starts, so a login with N accounts can wait up to N × 5 seconds. The
    /// positions received are returned rather than blocking indefinitely, without
    /// the flat reports that need every account's listing to be complete. The balances are read at
    /// the same time, as [`fetch_balances`](ExecutionClient::fetch_balances) reads them.
    ///
    /// Each read uses IB's positions-multi request for that account, whose replies
    /// carry a request ID, so concurrent calls on clones of this client never read
    /// each other's listing.
    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        check_instruments(&self.contracts, instruments)?;
        let instruments_filter = instruments_filter(instruments);

        let client = self.client.clone();
        let contracts = self.contracts.clone();
        let positions_filter = instruments_filter.clone();
        let read_positions = move |accounts: Vec<AccountId>| {
            let instruments_filter = positions_filter;
            let mut positions = PositionAggregator::default();
            let mut listed_all = true;
            for account in accounts {
                listed_all &= read_account_positions(
                    &client,
                    account,
                    &contracts,
                    instruments_filter.as_ref(),
                    &mut positions,
                )?;
            }
            if listed_all {
                positions.listing_ended();
            }

            // The check at the start refused any requested instrument whose contract ID does
            // not resolve back to it, and a registered name stays registered, so each one IB
            // listed no position for is flat.
            let requested: Vec<_> = instruments_filter.iter().flatten().cloned().collect();
            Ok::<_, UnindexedClientError>((positions, requested))
        };

        // One listing of the login's accounts serves both reads, which then run at the same time.
        let accounts_future = async {
            let accounts = self.login_accounts().await?;
            let (balances, positions) = tokio::join!(
                self.balances_of(accounts.clone(), assets),
                tokio::task::spawn_blocking(move || read_positions(accounts)),
            );
            let balances = balances?;
            let (positions, requested) = positions
                .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))??;
            Ok::<_, UnindexedClientError>((balances, positions, requested))
        };

        let client = self.client.clone();
        let contracts = self.contracts.clone();
        let order_ids = self.order_ids.clone();
        let listings = self.listings.clone();
        let clock = self.clock.clone();
        let session_zone = self.session_zone.clone();
        let orders_future = tokio::task::spawn_blocking(move || {
            let listing = listings.open_orders(&client)?;
            Ok::<_, UnindexedClientError>(open_orders_from_listing(
                listing,
                client.client_id(),
                &contracts,
                &order_ids,
                session_zone.as_ref(),
                clock.now(),
            ))
        });

        // ibapi routes responses by request_id via thread-safe channels (RwLock<HashMap>),
        // so concurrent requests on the same client are safe. The open-order listing is a shared
        // request, serialized by `ListingLock`.
        let (accounts_result, orders_result) = tokio::join!(accounts_future, orders_future);
        let (balances, positions, requested) = accounts_result?;
        let listed = match orders_result
            .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))?
        {
            Ok(mut listed) => {
                if let Some(filter) = &instruments_filter {
                    listed.retain(|listed| filter.contains(&listed.instrument));
                }
                Some(listed)
            }
            Err(error) => {
                warn!(
                    %error,
                    "Could not read IBKR's open orders for the account snapshot; no instrument's \
                     orders are reported complete"
                );
                None
            }
        };
        if let Some(listed) = &listed {
            remember_listed(&self.known_live, listed);
        }
        let mut orders = SnapshotOrders::new(listed);

        // An instrument with open orders is attributed by contract ID too, so its position is
        // reported along with them.
        let reported = positions.into_reports(
            Timestamp::now(),
            requested
                .iter()
                .chain(orders.instruments())
                .collect::<HashSet<_>>(),
        )?;
        let mut instrument_snapshots = Vec::with_capacity(reported.len());
        for (instrument, position) in reported {
            let (orders, orders_complete) = orders.take(&instrument);
            instrument_snapshots.push(InstrumentAccountSnapshot {
                instrument,
                orders: orders.into_iter().map(OrderReport::state_only).collect(),
                orders_complete,
                position,
                isolated: None,
            });
        }
        // Instruments with open orders whose positions the read did not finish listing.
        instrument_snapshots.extend(orders.into_rest().map(|(instrument, (orders, complete))| {
            InstrumentAccountSnapshot {
                instrument,
                orders: orders.into_iter().map(OrderReport::state_only).collect(),
                orders_complete: complete,
                position: PositionReport::Unreported,
                isolated: None,
            }
        }));

        Ok(AccountSnapshot {
            exchange: ExchangeId::Ibkr,
            balances,
            instruments: instrument_snapshots,
        })
    }

    /// Stream account events (order updates, fills, commissions).
    ///
    /// # Thread Lifecycle
    ///
    /// Spawns two background threads: `ibkr-order-stream` reads the blocking IB
    /// subscription, and `ibkr-recovery` watches for gaps in event delivery
    /// (see below). The watcher exits within about a second of the returned
    /// `BoxStream` being dropped or the stream ending, or once the recovery or
    /// order check in progress then ends. The reader exits when:
    /// - The returned `BoxStream` is dropped (channel closes), or the stream has
    ///   ended, and the next IB event arrives
    /// - The IB subscription ends
    ///
    /// **Important:** If IB is stalled (no events flowing), the reader thread blocks
    /// on the iterator. Dropping the stream signals termination, but the thread won't
    /// observe it until the next IB event arrives. A shutdown does end the
    /// subscription, so the thread exits then.
    ///
    /// # Reconnects and Recovery
    ///
    /// `ibapi` reconnects its socket to TWS/Gateway by itself, and this stream
    /// stays open across that: a transient drop produces neither an error nor
    /// `StreamTerminated`. TWS does not resend what it sent while the socket was
    /// down, and TWS losing its own link to IB's servers (notice 1100) opens the
    /// same kind of gap. Once delivery is restored, this stream asks TWS for the
    /// last seven days of executions and emits the ones from the gap as `Trade` events. The
    /// gap is taken to start up to a poll interval before the drop was noticed,
    /// minus a lookback margin. Trades the stream already delivered are not
    /// emitted twice. The log line `Recovered IBKR fills after a gap in event
    /// delivery` marks one.
    ///
    /// When that read fails three times for a reason other than the transport
    /// dropping again, the gap is given up: the stream sends one
    /// `AccountEventKind::FillRecoveryGaveUp` covering every instrument, from the
    /// start of the gap to when it gave up, and stays open. Read that span with
    /// [`ExecutionClient::fetch_trades`].
    ///
    /// A gap that starts before the span IB surely holds (see `fetch_trades`' `held_since`) is
    /// reported too, even though the read succeeds: after the recovered trades, one
    /// `FillRecoveryGaveUp` with `FillRecoveryFailure::VenueRetention` covers the part before
    /// that span, ending the moment before `held_since`. `fetch_trades` cannot read that part
    /// either, so reconcile it from another source.
    ///
    /// **Orders that ended during the gap.** After the fills, recovered or given
    /// up, the stream checks how each order the client holds as live ended:
    /// those placed through it, listed by `fetch_open_orders` or
    /// `account_snapshot`, or reported live on this stream, and not yet seen to
    /// end. It lists the open orders once, and looks up each held order the
    /// listing no longer shows in IB's completed orders, as
    /// [`OrderStatusClient::fetch_ended_orders`] does. Each that ended is sent
    /// as an `OrderSnapshot` of its inactive state, under `StrategyId::unknown`,
    /// and its client order id is freed, as when the stream reports an order
    /// ending itself. An order IB lists as neither is dropped from the set with a
    /// warning. A check that fails is retried after 1, 2, 4, 8 and 16 minutes
    /// while connected, then given up with an error log: an order that ended
    /// then stays live in engine state until the next gap's check, so reconcile
    /// with `fetch_open_orders`. The client holds at most 4,096 orders as live,
    /// forgetting the oldest beyond that. The check reads IB's listings on the
    /// recovery thread, each bounded by a 10-second stall timeout, and the thread
    /// reads notices again once it ends.
    ///
    /// Call this within a Tokio runtime with its time driver enabled, as
    /// `#[tokio::main]` and `Runtime::new` build: the recovery thread runs the
    /// order check on the runtime this was called on.
    ///
    /// While TWS reports its link to IB's servers lost (1100), nothing marks the
    /// gap on this stream until the link is restored and the recovered fills
    /// arrive.
    ///
    /// The stream ends with `StreamTerminated` when the client shuts down for
    /// good, because `ibapi` gave up reconnecting, [`IbkrClient::disconnect`] was
    /// called, or TWS/Gateway ended the API session. Called on a client that has
    /// already shut down, this method fails, so replace the client.
    ///
    /// # Duplicate Events
    ///
    /// Orders submitted via `open_order()` will emit `OrderSnapshot` events on
    /// this stream in addition to the response from `open_order()` itself. This
    /// is inherent to IB's API — both the per-order subscription and the global
    /// order update stream receive the same `OrderStatus` events. Callers should
    /// deduplicate if needed.
    ///
    /// `Trade` events are delivered once each. Executions that answer an
    /// executions request, such as [`ExecutionClient::fetch_trades`], are not
    /// reported here as fills.
    ///
    /// # Corrections
    ///
    /// IB reports a corrected execution as a further execution whose id differs
    /// only in the digits after the final period (`….01.02` corrects `….01.01`).
    /// It is sent as `AccountEventKind::TradeAmended`, `Corrected`, with the
    /// correction as the replacement `Trade`, once its commission report arrives.
    /// IB gives a correction no time, so its `time_exchange` is this host's, on
    /// the clock the client stamps its order reports with, which never goes back.
    /// Its `original` is the revision this stream delivered before, or, for an
    /// execution from before the stream, the revision the correction's id says
    /// it corrects. A revision older than one already delivered is dropped.
    /// Fills recovered after a gap are delivered originals first, so a
    /// correction recovered with them comes after every original in the gap,
    /// not in time order.
    /// Each correction is logged at `warn!` when it arrives, so one that never
    /// gets a commission report is still seen. IB documents no busts.
    ///
    /// The revisions delivered are remembered in a bounded cache, like the dedup
    /// cache. A correction of an execution the cache has forgotten names the
    /// previous revision by its id, which is the original unless an
    /// intermediate revision was delivered and forgotten too.
    ///
    /// One case loses a fill: a correction that arrives live after a reconnect,
    /// before recovery has delivered its original from the gap. The correction
    /// is sent naming the original, and recovery then drops the original as
    /// older than a revision already delivered, so the trade reaches the stream
    /// only as the amendment.
    ///
    /// # Order terms
    ///
    /// IB sends an order's terms (an `openOrder`) when the order is placed or modified in place,
    /// and when the open orders are listed on this connection, such as by
    /// [`ExecutionClient::fetch_open_orders`], [`ExecutionClient::account_snapshot`] or the gap
    /// check above. Each is followed by the order's status. For an order this client tracks, the
    /// `OrderSnapshot` of that status states the terms IB sent ([`OrderReport::reported`]), so a
    /// change made outside this client, as by hand in TWS, reaches the engine. Every other
    /// `OrderSnapshot` here states none. IB sends the pair more than once for one change, and
    /// each states the same terms. IB also sends it each time a trailing stop-limit's stop trails;
    /// the stop stated is the one held for the order: the one it was placed with, or for an order
    /// adopted from a listing, the one listed then (see [`OrderKind::TrailingStopLimit`]'s
    /// `stop_price`), so these state no change. Terms IB sends with `PendingSubmit` or
    /// `ApiPending` are not yet validated: IB sends a modify's requested terms so while it still
    /// processes an earlier one, and may refuse it, reverting to the terms before. They are not
    /// adopted, and the status after them states none.
    ///
    /// IB gives an order's terms and status no time, so every order report built from them, here or
    /// in a listing, is stamped with this host's time when it is made, held so that it never goes
    /// back. The
    /// reports stating terms all come from this stream, in the order IB sent them, so their
    /// stamps order them. A change made while the gateway is logged out of IB, such as by hand in
    /// another session that took over the login, is reported when IB next sends the order's
    /// terms: IB sends them when the gateway logs back in, and the gap check lists the open
    /// orders after that too. One made while no client is connected is reported once one
    /// connects and lists the open orders.
    ///
    /// # Filter Parameters
    ///
    /// The `assets` and `instruments` parameters are currently ignored. IB's
    /// `order_update_stream()` returns events for all orders on the account.
    /// Callers subscribing for a specific instrument will receive events for
    /// all instruments.
    ///
    /// # Errors
    ///
    /// [`UnindexedClientError::Internal`] when the client has given up reconnecting or has shut
    /// down: replace it (see [Caller Responsibilities]). Opening the stream sends nothing to IB,
    /// so it succeeds while `ibapi` reconnects, and the stream then recovers the gap as described
    /// above.
    ///
    /// [Caller Responsibilities]: crate::client::ibkr#caller-responsibilities
    async fn account_stream(
        &self,
        _assets: &[AssetNameExchange],
        _instruments: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        let client = self.client.clone();

        // M-8 fix: Wrap blocking subscription call in spawn_blocking
        let (notices, order_sub) = tokio::task::spawn_blocking(move || {
            // Notices first, so a reconnect that lands while the order stream is being set up is
            // not missed.
            let notices = client.notice_stream();
            client.order_update_stream().map(|sub| (notices, sub))
        })
        .await
        .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))?
        .map_err(|e| read_error("order updates", e))?;

        let scope = self.execution_scope();
        let mut reader = OrderUpdateReader {
            scope,
            contracts: self.contracts.clone(),
            session_zone: self.session_zone.clone(),
            order_ids: self.order_ids.clone(),
            pending_cancels: self.pending_cancels.clone(),
            exec_buffer: self.execution_buffer.clone(),
            clock: self.clock.clone(),
            restated: fnv::FnvHashSet::default(),
        };

        let (tx, rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            self.known_live.clone(),
            self.clock.clone(),
        );

        // Spawned before the reader: if the reader fails to spawn, `rx` drops with the error and
        // the watcher sees its consumer gone.
        let watcher = recovery::RecoveryWatcher {
            client: self.client.clone(),
            notices,
            contracts: self.contracts.clone(),
            order_ids: self.order_ids.clone(),
            pending_cancels: self.pending_cancels.clone(),
            pending: self.execution_buffer.clone(),
            known: self.known_live.clone(),
            listings: self.listings.clone(),
            earlier_completions: self.earlier_completions.clone(),
            clock: self.clock.clone(),
            session_zone: self.session_zone.clone(),
            sink: sink.clone(),
            runtime: tokio::runtime::Handle::current(),
            scope,
        };
        let watcher_sink = sink.clone();
        std::thread::Builder::new()
            .name("ibkr-recovery".to_string())
            .spawn(move || {
                // Same panic policy as the reader below: a panic ends recovery, and a stream that
                // can no longer recover must say so rather than stay open.
                if let Err(panic_info) = catch_unwind(AssertUnwindSafe(|| watcher.run())) {
                    let msg = panic_message(panic_info.as_ref());
                    error!("IBKR recovery worker panicked: {msg}");
                    watcher_sink.terminate(StreamTerminationReason::Error(format!(
                        "IBKR recovery worker panicked: {msg}"
                    )));
                }
            })
            .map_err(|e| UnindexedClientError::TaskFailed(format!("thread spawn: {e}")))?;

        std::thread::Builder::new()
            .name("ibkr-order-stream".to_string())
            .spawn(move || {
                // Panic safety: parking_lot mutexes do not poison on panic, so shared state
                // (ContractRegistry, OrderIdMap, etc.) remains usable. catch_unwind unwinds only
                // the inner closure — `sink` lives in this outer thread closure and is still open
                // afterward, so the panic handler below emits a terminal StreamTerminated
                // (a panic is a terminal stream death like any other).
                let result = catch_unwind(AssertUnwindSafe(|| {
                    reader.forward(&order_sub, &sink);
                }));

                if let Err(panic_info) = result {
                    let msg = panic_message(panic_info.as_ref());
                    error!("Order stream worker panicked: {msg}");
                    // A panic is a terminal stream death — surface it in-band so the consumer
                    // gets a programmatic signal rather than inferring EOF.
                    // Best-effort: a no-op if the consumer already dropped rx.
                    sink.terminate(StreamTerminationReason::Error(format!(
                        "IBKR order-update worker panicked: {msg}"
                    )));
                }
            })
            .map_err(|e| UnindexedClientError::TaskFailed(format!("thread spawn: {e}")))?;

        Ok(Box::pin(
            tokio_stream::wrappers::UnboundedReceiverStream::new(rx),
        ))
    }

    /// Cancel an order.
    ///
    /// # Async Cancel Semantics
    ///
    /// Returns `Ok(Cancelled)` when the cancel request is **submitted**, not when
    /// the order is confirmed cancelled. The actual cancellation confirmation comes
    /// via `account_stream` as an `OrderStatus::Cancelled` event.
    ///
    /// The order ID mapping is retained until terminal status is received via
    /// `account_stream`, ensuring fill events arriving between cancel request and
    /// confirmation are not lost.
    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseCancel {
        let key = OrderKey {
            exchange: request.key.exchange,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };

        let ib_order_id = match self.order_ids.get_ib_id(&request.key.cid) {
            Some(id) => id,
            None => {
                return OrderResponseCancel {
                    key,
                    state: Err(crate::error::OrderError::Rejected(ApiError::OrderRejected(
                        "order ID not found in map".to_string(),
                    ))),
                };
            }
        };

        let client = self.client.clone();

        let result = tokio::task::spawn_blocking(move || client.cancel_order(ib_order_id)).await;

        match result {
            Ok(Ok(_sub)) => {
                // Track user-initiated cancel for Cancelled vs Expired differentiation.
                // Insert only after cancel request succeeded — avoids stale entries if
                // the future is dropped before reaching this branch.
                self.pending_cancels.insert(ib_order_id);

                // H-3 fix: Do NOT remove order_ids here. The mapping is needed to
                // correlate any fill events that arrive between now and when IB
                // confirms the cancel. Removal happens in account_stream when
                // OrderStatus::Cancelled is received.
                OrderResponseCancel {
                    key,
                    state: Ok(cancel_accepted(ib_order_id, self.clock.now())),
                }
            }
            Ok(Err(e)) => {
                error!(order_id = ib_order_id, error = %e, "Failed to cancel order");
                OrderResponseCancel {
                    key,
                    state: Err(send_error(&e, e.to_string())),
                }
            }
            Err(e) => {
                error!(order_id = ib_order_id, error = %e, "Task join error");
                OrderResponseCancel {
                    key,
                    state: Err(crate::error::OrderError::Rejected(ApiError::OrderRejected(
                        e.to_string(),
                    ))),
                }
            }
        }
    }

    /// Submit an order to IB.
    ///
    /// # Venue options
    /// [`RequestOpen::venue_options`](crate::order::request::RequestOpen::venue_options) may carry
    /// [`IbkrOrderOptions`](crate::order::venue_options::IbkrOrderOptions), such as an
    /// [IB algo](crate::order::venue_options::IbAlgo) to work the order; an algo on a combo is
    /// refused unsent with [`OrderError::UnsupportedVenueOptions`]. IB answers an algo it refuses for the order with an error that rejects it, such as
    /// 442 for an order routed to a named exchange. An algo order sent outside regular trading
    /// hours is held until the session opens: this client never lets an order work outside them.
    ///
    /// # Client order ids
    ///
    /// The client order id is sent as the order's IB order reference, so it must be at most 128
    /// ASCII characters; any other is refused before anything is sent. TWS does not check the
    /// reference's uniqueness, so this client keeps each id unique itself: an open
    /// under an id that a live order holds is refused before anything is sent, as
    /// [`ApiError::DuplicateClientOrderId`], and the live order is unaffected. An order stops
    /// holding its id when the account stream reports it `Filled`, `Cancelled` or `Inactive`, or
    /// when this open answers it ended (IB cancelled it as it was placed), or when
    /// [`clear_stale_order_ids`](IbkrClient::clear_stale_order_ids) reaps it, or when the
    /// account stream's check after a gap finds it ended. Without a running
    /// [`account_stream`](Self::account_stream), no order is reported ended, and an id is held
    /// until reaped.
    ///
    /// An open whose outcome is unknown ([`OrderError::is_outcome_unknown`]) keeps holding its id,
    /// as TWS may hold the order. If the order was never placed, the id is held until reaped, so
    /// retry such an open under a new id.
    ///
    /// A cancel names the live order under its id, so cancelling a filled order's id once it is
    /// freed is refused locally as not found, rather than at TWS.
    ///
    /// # Cancellation Safety
    ///
    /// This future registers the order ID mapping before submitting to IB.
    /// If the future is cancelled (e.g., via `tokio::select!` timeout) after
    /// registration but before completion:
    /// - The order may still be submitted to IB
    /// - The order ID mapping will leak (not cleaned up)
    /// - Subsequent fills will be processed via `account_stream`
    /// - The client order id stays held, so a retry under it is refused as
    ///   [`ApiError::DuplicateClientOrderId`] until the account stream reports
    ///   the order ended or `clear_stale_order_ids` reaps it. Retry under a
    ///   fresh id. The same holds when this returns `Open` without a status
    ///   from TWS.
    ///
    /// Callers should avoid cancelling this future mid-flight. If timeout
    /// behavior is needed, prefer setting IB's native order timeout via
    /// `TimeInForce` instead.
    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
        let key = OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };

        // Margin is account-level at IBKR: no order flag borrows or repays, so no effect is
        // honoured.
        if let Some(effect) = request.state.margin_effect {
            return Order {
                key,
                side: request.state.side,
                price: request.state.price,
                quantity: request.state.quantity,
                kind: request.state.kind,
                time_in_force: request.state.time_in_force,
                state: OrderState::inactive(OrderError::UnsupportedMarginEffect(effect)),
            };
        }
        let refused = |error: UnindexedOrderError| Order {
            key: key.clone(),
            side: request.state.side,
            price: request.state.price,
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state: OrderState::inactive(error),
        };
        let contract = match self.contracts.get_contract(request.key.instrument) {
            Some(c) => c,
            None => {
                return Order {
                    key,
                    side: request.state.side,
                    price: request.state.price,
                    quantity: request.state.quantity,
                    kind: request.state.kind,
                    time_in_force: request.state.time_in_force,
                    state: OrderState::inactive(OrderError::Rejected(ApiError::InstrumentInvalid(
                        request.key.instrument.clone(),
                        "contract not registered".to_string(),
                    ))),
                };
            }
        };

        let algo = match order::algo_for(request.state.venue_options.as_ref(), &contract) {
            Ok(algo) => algo,
            Err(error) => return refused(error),
        };

        let ib_order = match order::build_named_ib_order(
            &request.key.cid,
            request.state.side,
            request.state.quantity,
            &request.state.kind,
            request.state.price,
            &request.state.time_in_force,
            &algo,
        ) {
            Ok(o) => o,
            Err(error) => {
                return Order {
                    key,
                    side: request.state.side,
                    price: request.state.price,
                    quantity: request.state.quantity,
                    kind: request.state.kind,
                    time_in_force: request.state.time_in_force,
                    state: OrderState::inactive(error),
                };
            }
        };

        let ib_order_id = self.allocate_order_id();

        // Store order context for reconstructing Order from OrderStatus callbacks
        let context = OrderContext {
            instrument: request.key.instrument.clone(),
            side: request.state.side,
            price: request.state.price,
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            algo,
        };
        // Before anything is sent: TWS does not check the uniqueness of the order reference that
        // carries the client order id, so this is the only place a second live order under it can
        // be refused. A refused id simply skips the allocated ID. Marked placing until the
        // placement answers (`settle_placement`).
        if let Err(in_use) =
            self.order_ids
                .register_placing(request.key.cid.clone(), ib_order_id, context)
        {
            return Order {
                key,
                side: request.state.side,
                price: request.state.price,
                quantity: request.state.quantity,
                kind: request.state.kind,
                time_in_force: request.state.time_in_force,
                state: OrderState::inactive(OrderError::Rejected(
                    ApiError::DuplicateClientOrderId(in_use.to_string()),
                )),
            };
        }
        // The id names no live order, so this is a new order under it, though an earlier one
        // under it ended.
        self.known_live.lock().placing(&request.key.cid);

        let client = self.client.clone();
        let side = request.state.side;
        let price = request.state.price;
        let req_quantity = request.state.quantity;
        let kind = request.state.kind;
        let tif = request.state.time_in_force;

        // Move both place_order AND subscription iteration into spawn_blocking
        // to avoid blocking Tokio worker threads on IB's synchronous iterator. The placement's
        // mark is settled in there, so it is settled even if this future is dropped.
        let order_ids = self.order_ids.clone();
        let result = tokio::task::spawn_blocking(move || {
            let placed = place_and_await(&client, ib_order_id, &contract, &ib_order);
            settle_placement(&order_ids, ib_order_id, &placed);
            placed
        })
        .await;

        // Recorded only once sent: an open refused before sending, as under a client order id a
        // live order holds, must not end that order in the set.
        let order = match result {
            Ok(Ok(Placed::Working(filled))) => {
                // IB always returns order status via subscription - never immediate fills.
                // The filled quantity here is from the OrderStatus event, not a complete fill.
                Order {
                    key,
                    side,
                    price,
                    quantity: req_quantity,
                    kind,
                    time_in_force: tif,
                    state: OrderState::active(Open::new(
                        VenueOrderId::Assigned(OrderId::new(format_smolstr!("{}", ib_order_id))),
                        self.clock.now(),
                        filled,
                    )),
                }
            }
            Ok(Ok(Placed::Ended(status))) => Order {
                key,
                side,
                price,
                quantity: req_quantity,
                kind,
                time_in_force: tif,
                state: ended_at_placement(
                    &status,
                    req_quantity,
                    &tif,
                    &self.pending_cancels,
                    self.clock.now(),
                ),
            },
            Ok(Ok(Placed::Unresolved)) => {
                // Subscription exhausted without terminal status. The order WAS submitted
                // (we have an IB order ID), but we lost tracking. Return Open with zero
                // filled — caller can query via fetch_open_orders or wait for account_stream.
                warn!(
                    ib_order_id,
                    "Order subscription ended without terminal status, returning Open"
                );
                Order {
                    key,
                    side,
                    price,
                    quantity: req_quantity,
                    kind,
                    time_in_force: tif,
                    state: OrderState::active(Open::new(
                        VenueOrderId::Assigned(OrderId::new(format_smolstr!("{}", ib_order_id))),
                        self.clock.now(),
                        Decimal::ZERO,
                    )),
                }
            }
            Ok(Err(error)) => {
                release_failed_open(&self.order_ids, ib_order_id, &error);
                Order {
                    key,
                    side,
                    price,
                    quantity: req_quantity,
                    kind,
                    time_in_force: tif,
                    state: OrderState::inactive(error),
                }
            }
            Err(e) => {
                self.order_ids.remove_by_ib_id(ib_order_id);
                Order {
                    key,
                    side,
                    price,
                    quantity: req_quantity,
                    kind,
                    time_in_force: tif,
                    state: OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                        e.to_string(),
                    ))),
                }
            }
        };
        self.known_live
            .lock()
            .placed(&order.key, order.quantity, order.kind, &order.state);
        order
    }

    /// The price, the total quantity (up or down) and the trigger price, several at once, through
    /// IB's modify: see [`amend_order`](Self::amend_order). The order keeps its IB order id. What
    /// an amend does to its place in the queue is the routed exchange's rule, so it is
    /// [`AmendPriority::Unknown`](crate::order::amend::AmendPriority::Unknown).
    fn amend_support(&self) -> AmendSupport {
        IBKR_AMEND
    }

    /// Amends the order through IB's modify: `placeOrder` again under its IB order id, carrying
    /// the whole order as the amend leaves it, built as [`open_order`](Self::open_order) builds
    /// one. The total quantity sent includes what has filled.
    ///
    /// IB sends no answer of its own to a modify, so the answer is the first of:
    /// - **Made:** IB sends the order again carrying each value the amend wrote as `Submitted`,
    ///   or in another status it has validated (`PreSubmitted`, as for an order IB holds: a stop
    ///   waiting for its trigger, or any order outside the session) followed by nothing saying
    ///   otherwise for a second, so such an amend is answered a second after IB's echo. IB echoes
    ///   a modify of an order working at the exchange `PreSubmitted` before it decides, and one
    ///   its price check refuses too, so that echo alone does not answer at once. Nor does an echo
    ///   in `PendingSubmit` or `ApiPending`: the terms are the amend's as requested, not yet
    ///   validated, as IB sends them for an amend that reaches it while it still processes an
    ///   earlier one, then makes or refuses the amend, up to seconds later. The answer is the
    ///   order's terms as IB states them, its fill as when the amend was sent (the account stream
    ///   brings it up to date), and the IB order id it keeps. The terms this client holds for the
    ///   order are updated at once, with or without a running account stream, which reports the
    ///   change as well.
    /// - **Refused:** an error naming the order, or a status saying the order filled
    ///   ([`ApiError::OrderAlreadyFullyFilled`]) or was cancelled
    ///   ([`ApiError::OrderAlreadyCancelled`]) first. IB's 104, "Can't modify a filled order", is
    ///   [`ApiError::OrderNotLive`] carrying IB's code and text, since IB sends it for a cancelled
    ///   order too: look the order up to learn how it ended. Any other error is
    ///   [`ApiError::OrderRejected`] carrying IB's code and text. IB leaves a refused order
    ///   as it was. A status saying `Inactive` does not refuse it.
    /// - **Refused, the order ended** ([`OrderError::AmendEndedOrder`] with
    ///   [`AmendRefusal::Venue`](crate::error::AmendRefusal::Venue)): IB began cancelling the
    ///   order (`PendingCancel`, or `ApiCancelled`) before any answer above, then refused the
    ///   amend with 201 or 104, or ended the order. IB refuses a modify that its price check
    ///   rejects, one priced far through the market, by cancelling the order: the 201 "too late
    ///   to replace" carries no reason, and the account stream reports the order `Cancelled`,
    ///   IB's reason following in error 202.
    /// - **Unknown** ([`OrderError::Connectivity`]): neither within 10 seconds, the connection
    ///   lost, the answer's subscription ended before either, the answer ended by a notice IB
    ///   sends for an order it holds (399 before the session opens, 404 while it locates shares),
    ///   or an error other than 201 or 104 after IB began cancelling the order, since a cancel can
    ///   still fail. The manager then looks the order up. A
    ///   notice IB sends for the order without ending the answer, such as a 399 warning, is read
    ///   past, and the time it took counts toward the 10 seconds.
    ///
    /// Refused without sending:
    /// - an amend [`amend_support`](Self::amend_support) does not permit, or one
    ///   [`RequestAmend::amended`](crate::order::amend::RequestAmend::amended) refuses;
    /// - an amend of a trailing stop or trailing stop-limit, with
    ///   [`AmendRefusal::NotOnKind`](crate::error::AmendRefusal::NotOnKind): the order would be
    ///   sent again with the stop it was placed with, while IB has since trailed it;
    /// - an order whose time in force IB never stated, with
    ///   [`AmendRefusal::TimeInForceUnknown`](crate::error::AmendRefusal::TimeInForceUnknown);
    /// - an order this client does not track, or on an instrument with no registered contract.
    ///
    /// # Known limitations
    /// - Only the API client that placed the order can modify it. This client tracks only orders
    ///   placed under its own API client id, its own and those a listing adopts after a restart
    ///   under the same id, so an order of another API client is refused unsent as untracked.
    /// - The order is rebuilt from the terms this client holds, which carry no field it does not
    ///   send itself. A field set on the order by hand in TWS, such as trading outside regular
    ///   hours, is dropped by the amend, or IB refuses the amend (error 105).
    /// - IB counts each modify toward its order-efficiency ratio and its 50-messages-per-second
    ///   limit, as it counts an open.
    /// - An amend sent while IB still processes an earlier one on the order (IB sends each made
    ///   amend's order twice, about 200 ms apart) can wait past the 10 seconds for IB to validate
    ///   it, and is then unknown. IB has also refused such an amend outright ("Duplicate ID",
    ///   "Prior submit/modify was rejected"), which is reported as refused.
    /// - A cancel of the order sent while the amend awaits its answer takes the answer's route,
    ///   since IB answers both under the order's IB order id: once IB reports cancelling the
    ///   order before the amend is answered, the amend is answered refused with the order ended,
    ///   or unknown if nothing follows or an error other than 201 or 104 does, and the manager
    ///   looks the order up. IB sends 201 for any refusal, so an amend IB refuses for another
    ///   reason while the cancel is pending is answered with the order ended even if the cancel
    ///   then fails. A second amend of the
    ///   order sent while the first awaits its answer leaves the first's outcome unknown after the
    ///   10 seconds.
    /// - A modify IB's price check refuses is answered refused with the order ended only when IB
    ///   begins cancelling the order before it echoes the new terms `Submitted` and within a
    ///   second of its first echo of them (about 200 ms on IB's paper account). Otherwise the
    ///   amend is answered made, and the account stream then reports the order cancelled.
    /// - An amend of an order IB holds, such as a stop or stop-limit waiting for its trigger, or
    ///   any order outside the session, is answered a second after IB's echo of the new terms,
    ///   since IB never states such an order `Submitted`. A stop moved by repeated amends moves
    ///   at most about once a second.
    /// - Dropping the returned future once the modify is written does not stop the wait for its
    ///   answer, which runs to its end and is discarded: the terms this client holds for the order,
    ///   and the quantity its fills are measured against, are then not updated by the amend, but
    ///   by the account stream's report of it, when one runs.
    async fn amend_order(
        &self,
        request: OrderRequestAmend<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseAmend {
        let key = request.key.clone().into_owned_instrument();
        let refused = |key, error| OrderEvent {
            key,
            state: Err(error),
        };
        let patch = request.state.patch;

        let amended = match IBKR_AMEND
            .permits(&request.state)
            .and_then(|()| amend::check_amendable(&request.state.current.kind, &patch))
            .and_then(|()| request.state.amended())
        {
            Ok(amended) => amended,
            Err(refusal) => return refused(key, OrderError::AmendRefused(refusal)),
        };
        let time_in_force = match amended.known_time_in_force() {
            Ok(time_in_force) => time_in_force,
            Err(refusal) => return refused(key, OrderError::AmendRefused(refusal)),
        };

        let instrument = request.key.instrument;
        let Some(contract) = self.contracts.get_contract(instrument) else {
            return refused(
                key,
                OrderError::Rejected(ApiError::InstrumentInvalid(
                    instrument.clone(),
                    "contract not registered".to_string(),
                )),
            );
        };
        let Some((ib_order_id, held)) = self.order_ids.live_order(&key.cid) else {
            return refused(
                key,
                OrderError::Rejected(ApiError::OrderRejected(
                    "order ID not found in map".to_string(),
                )),
            );
        };

        let ib_order = match order::build_named_ib_order(
            &key.cid,
            amended.side,
            amended.quantity,
            &amended.kind,
            amended.price,
            &time_in_force,
            &held.algo,
        ) {
            Ok(order) => order,
            Err(error) => return refused(key, error),
        };

        let client = self.client.clone();
        let session_zone = self.session_zone.clone();
        let sent = amended.clone();
        let result = tokio::task::spawn_blocking(move || {
            let sub = client
                .place_order(ib_order_id, &contract, &ib_order)
                .map_err(|e| send_error(&e, e.to_string()))?;
            Ok(
                AmendReader::new(ib_order_id, &held, &patch, &sent, session_zone.as_ref())
                    .await_answer(|left| sub.next_timeout(left)),
            )
        })
        .await;

        let state = match result {
            Ok(Ok(AmendAnswer::Made(stated))) => {
                let open = Open::new(
                    VenueOrderId::Assigned(OrderId::new(format_smolstr!("{ib_order_id}"))),
                    self.clock.now(),
                    request.state.filled,
                );
                Ok(record_made_amend(
                    &self.known_live,
                    &self.order_ids,
                    &key,
                    ib_order_id,
                    stated,
                    open,
                ))
            }
            Ok(Ok(AmendAnswer::Refused(error))) => {
                warn!(ib_order_id, %error, "IBKR refused an amend");
                Err(error)
            }
            Ok(Ok(AmendAnswer::Unknown(error))) => {
                warn!(ib_order_id, %error, "IBKR amend outcome unknown; the manager looks the order up");
                Err(OrderError::Connectivity(error))
            }
            Ok(Err(error)) => Err(error),
            // The modify may have been sent before the task failed.
            Err(e) => Err(OrderError::Connectivity(ConnectivityError::Socket(
                e.to_string(),
            ))),
        };
        OrderEvent { key, state }
    }

    /// Fetch account balances.
    ///
    /// # Limitations
    ///
    /// IB's account values carry no time, so each balance's `time_exchange` is this host's time
    /// when the first request for them was sent, as the [`ExecutionClient::fetch_balances`]
    /// contract describes. IB updates an account's values when they change, and otherwise about
    /// every 3 minutes. It does not document how old the values that answer a request can be, so
    /// one read just after a fill may not include it.
    ///
    /// `free` is capped by a value from a second request, made at nearly the same time as the
    /// first. A change between the two can leave the cap off by that change until the next read.
    ///
    /// The accounts are read one after another, so the read takes longer the more accounts the
    /// login manages. A listing that IB stops sending for 10 seconds fails the whole read.
    ///
    /// # Errors
    ///
    /// As each [account read](crate::client::ibkr#account-read-errors). Also
    /// [`UnindexedClientError::Internal`] if IB lists no accounts for the login, if a listing of an
    /// account's values stops, with the connection up, before its end, or if IB lists no cash
    /// balance for one of the accounts: the balances of the others are not returned without it. A
    /// new client is not known to help with the last: check what the account's ledger shows in TWS.
    async fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let accounts = self.login_accounts().await?;
        self.balances_of(accounts, assets).await
    }

    /// Fetch the open orders this API client placed.
    ///
    /// IB numbers orders per API client, so orders other clients placed, and orders entered in
    /// TWS, are left out: their ids could name an order of this client's. IB reports orders
    /// entered in TWS under API client id 0, so a client connected as 0 keeps them.
    ///
    /// Each order is returned under the client order id it was placed with: the one this client
    /// tracks it under, or else the one its IB order reference carries. Its kind, price, quantity
    /// and time in force are read back from IB's listing; a tracked order whose listed terms do
    /// not read back keeps the terms held for it, as does one IB lists with terms it has not
    /// validated yet (`PendingSubmit` or `ApiPending`, as for an amend it is still processing),
    /// and a tracked trailing stop-limit keeps the stop
    /// held for it: the one it was placed with, or for an order adopted from a listing, the one
    /// listed then (see [`OrderKind::TrailingStopLimit`]'s `stop_price`). The orders state none of
    /// their terms (see [Order terms](IbkrClient#order-terms)): with the account stream running, IB
    /// copies the listing onto it, and the stream states them. An order
    /// this client does not track but placed under a client order id, such as one placed before
    /// a restart, is tracked from then on, so its fills and status reach the account stream and
    /// it can be cancelled. Every listed order of this client's is adopted so, whatever
    /// `instruments` asks for. An order without a reference, such as one placed by an earlier
    /// version of this client, or, for a client connected as 0, one entered in TWS, is returned
    /// under its IB order id; so is one whose reference names another order this client tracks.
    /// One whose order type or time in force this client never sends is left out, with a
    /// warning. Every order's filled quantity is the one IB reports with it.
    ///
    /// Each returned order named by the id it was placed with is held as live, for the account
    /// stream's check of how it ended after a gap.
    ///
    /// IB lists every client's open orders to every request for them, so this client and its
    /// clones read the listing one at a time.
    ///
    /// # Errors
    ///
    /// As each [account read](crate::client::ibkr#account-read-errors), including its refusal
    /// of an instrument it cannot match.
    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        Ok(self
            .list_open_orders(instruments)
            .await?
            .into_iter()
            .filter_map(|listed| listed.order)
            .collect())
    }

    /// Fetch historical trades (executions).
    ///
    /// # Limitations
    ///
    /// - IB lists executions from the last 7 days at most, counted in a time zone of its own. One
    ///   request reads them all, the span is applied client-side, and the read is always
    ///   complete (`resume: None`) for what IB returned. A span starting more than 5 days ago
    ///   has [`held_since`](TradesRead::held_since) set to 5 days ago, the most the read is sure
    ///   to reach: fills before it may be missing. For older executions, use IB's Flex Query or
    ///   Activity Statements.
    /// - Only the executions of orders this API client placed are returned, plus any
    ///   execution IB flags as an IB-initiated liquidation, whoever placed its order, as a
    ///   [`Liquidation`](crate::trade::TradeOrigin::Liquidation) trade. With
    ///   [`IbkrConfig::other_clients_fills`] set, every other client's execution IB sends is
    ///   returned too, as an [`External`](crate::trade::TradeOrigin::External) trade under
    ///   IB's permanent id for its order. An execution in a contract this client has not
    ///   registered is skipped either way.
    /// - Each trade's fees come from the commission report IB sends with its
    ///   execution (see [Fill fees](crate::client::ibkr#fill-fees) for what that figure includes).
    ///   An execution whose report IB did not send is returned with a zero
    ///   fee in [`UNKNOWN_FEE_ASSET`](execution::UNKNOWN_FEE_ASSET), with a warning.
    /// - Trades are returned in `time_exchange` order, then by id. A corrected execution keeps the
    ///   position of its first revision.
    ///
    /// # Errors
    ///
    /// As each [account read](crate::client::ibkr#account-read-errors), including its refusal
    /// of an instrument it cannot match.
    ///
    /// # Corrections
    ///
    /// IB reports a corrected execution as a further execution whose id differs
    /// only in the digits after the final period. Each execution is returned
    /// once, at its latest revision, under that revision's id: the replacement a
    /// `TradeAmended` on [`ExecutionClient::account_stream`] names.
    async fn fetch_trades(
        &self,
        start: Timestamp,
        end: Timestamp,
        instruments: &[InstrumentNameExchange],
    ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError> {
        check_instruments(&self.contracts, instruments)?;
        if start > end {
            return Ok(TradesRead::complete(Vec::new()));
        }
        let held_since = execution::executions_held_since(start, Timestamp::now());
        let client = self.client.clone();
        let contracts = self.contracts.clone();
        let scope = self.execution_scope();
        let session_zone = self.session_zone.clone();
        let instruments_filter = instruments_filter(instruments);

        tokio::task::spawn_blocking(move || {
            // Every client's executions: `scope` decides which are reported (see
            // `ExecutionScope::classify`).
            let sub = client
                .executions(execution::executions_filter())
                .map_err(|e| read_error("executions", e))?;

            let mut listing = Vec::new();
            read_listing(
                "executions",
                LISTING_STALL_TIMEOUT,
                || client.is_connected(),
                |timeout| sub.next_timeout(timeout),
                |item| {
                    listing.push(item);
                    ControlFlow::Continue(())
                },
            )?;

            let trades = trades_from_executions(
                listing,
                scope,
                &contracts,
                session_zone.as_ref(),
                start..=end,
                instruments_filter.as_ref(),
            );
            Ok(
                TradesRead::complete(execution::keep_latest_revisions(trades))
                    .with_held_since(held_since),
            )
        })
        .await
        .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))?
    }
}

/// The instruments a filtered read keeps, each once however often it is named, or `None` for an
/// empty `instruments`, the "return all" sentinel of the [`ExecutionClient`] reads.
fn instruments_filter(
    instruments: &[InstrumentNameExchange],
) -> Option<HashSet<InstrumentNameExchange>> {
    (!instruments.is_empty()).then(|| instruments.iter().cloned().collect())
}

/// The trades [`ExecutionClient::fetch_trades`] returns from what one executions request
/// listed: the executions `scope` reports, in registered contracts, at a time in `span`, in
/// `instruments` when that is given. Each is paired with the commission report IB lists after it.
///
/// An execution IB listed no commission report for is a trade with an unknown fee, warned about.
/// The trades are in time order, then by id.
fn trades_from_executions(
    listing: impl IntoIterator<Item = ibapi::orders::Executions>,
    scope: ExecutionScope,
    contracts: &ContractRegistry,
    session_zone: Option<&TimeZone>,
    span: std::ops::RangeInclusive<Timestamp>,
    instruments: Option<&HashSet<InstrumentNameExchange>>,
) -> Vec<Trade<AssetNameExchange, InstrumentNameExchange>> {
    use ibapi::orders::Executions;

    let awaiting_commission = ExecutionBuffer::new();
    let mut trades = Vec::new();
    for item in listing {
        match item {
            Executions::ExecutionData(data) => {
                let exec = &data.execution;
                let Some((order_id, origin)) = scope.classify(exec) else {
                    debug!(
                        exec_id = %exec.execution_id,
                        api_client_id = exec.client_id,
                        "Execution of another API client's order, skipping"
                    );
                    continue;
                };
                // Unlike the account stream, not warned about: a read of a span lists whatever
                // the account traded, and a contract never registered is not one this client
                // follows.
                let Some(instrument) = contracts.get_name_by_con_id(data.contract.contract_id)
                else {
                    continue;
                };
                if instruments.is_some_and(|filter| !filter.contains(&instrument)) {
                    continue;
                }
                match execution::parse_ib_timestamp(&exec.time, session_zone) {
                    Some(time) if span.contains(&time) => {
                        awaiting_commission.add_execution(
                            data,
                            ResolvedExecution {
                                instrument,
                                order_id,
                                origin,
                                time: Some(time),
                            },
                        );
                    }
                    Some(_) => {}
                    None => warn!(
                        exec_id = %exec.execution_id,
                        time = %exec.time,
                        "Unparseable timestamp in execution, skipping"
                    ),
                }
            }
            Executions::CommissionAndFeesReport(report) => {
                if let Some(trade) = awaiting_commission.complete_with_commission(&report) {
                    trades.push(trade);
                }
            }
        }
    }

    let without_commission = awaiting_commission.take_without_commission();
    if !without_commission.is_empty() {
        warn!(
            count = without_commission.len(),
            "IBKR executions arrived without a commission report; returned with an unknown fee"
        );
        trades.extend(without_commission);
    }
    // In time order. IB lists commission reports after their executions, and a map holds those
    // without one, so neither gives that order.
    trades.sort_by(|a, b| {
        a.time_exchange
            .cmp(&b.time_exchange)
            .then_with(|| a.id.cmp(&b.id))
    });
    trades
}

/// One of this API client's open orders, read back from an open-orders listing.
#[derive(Debug, Clone)]
struct ListedOpenOrder {
    instrument: InstrumentNameExchange,
    /// The order, or `None` when it cannot be read back: IB lists a shape this client never
    /// sends.
    order: Option<Order<ExchangeId, InstrumentNameExchange, Open>>,
    /// Whether the order is named by the client order id it was placed with, rather than by its
    /// IB order id.
    named_as_placed: bool,
    /// Whether IB listed the order's status, which carries its fill.
    paired_with_status: bool,
    /// Whether IB listed the order with terms it has not validated yet, other than those this
    /// client holds for it: an amend IB is still processing, which it may yet refuse. The order
    /// carries the terms held.
    amend_pending: bool,
}

impl ListedOpenOrder {
    /// Whether the order is reported exactly: read back, under the client order id it was placed
    /// with, and with the fill its status reports.
    fn is_exact(&self) -> bool {
        self.order.is_some() && self.named_as_placed && self.paired_with_status
    }
}

/// This API client's open orders from what one open-orders request listed, by IB order id, each
/// read back as [`open_order_from_listing`] does, with a good-till-date that names no zone read in
/// `session_zone`, and stamped `now`. Orders in contracts not registered, and orders that have
/// ended, are left out.
fn open_orders_from_listing(
    listing: impl IntoIterator<Item = ibapi::orders::Orders>,
    api_client_id: i32,
    contracts: &ContractRegistry,
    order_ids: &OrderIdMap,
    session_zone: Option<&TimeZone>,
    now: Timestamp,
) -> Vec<ListedOpenOrder> {
    use ibapi::orders::Orders;

    // IB lists each order, then its status, which carries the fill.
    let mut listed = std::collections::BTreeMap::new();
    let mut statuses = fnv::FnvHashMap::default();
    for item in listing {
        match item {
            Orders::OpenOrder(data) if data.order.client_id == api_client_id => {
                listed.insert(data.order.order_id, data);
            }
            Orders::OrderStatus(status) if status.client_id == api_client_id => {
                statuses.insert(status.order_id, status);
            }
            _ => {}
        }
    }
    listed
        .into_values()
        .filter_map(|data| {
            open_order_from_listing(
                &data,
                statuses.get(&data.order.order_id),
                contracts,
                order_ids,
                session_zone,
                now,
            )
        })
        .collect()
}

/// What `listed`, this client's open orders as listed, says of the order under `key`: live, or
/// [`VenueOrderStatus::Unknown`] when it is not listed, or is listed with an amend IB has not
/// validated yet ([`ListedOpenOrder::amend_pending`]).
fn status_from_listing(
    key: &crate::order::UnindexedOrderKey,
    listed: impl IntoIterator<Item = ListedOpenOrder>,
) -> VenueOrderStatus {
    let found = listed.into_iter().find_map(|listed| {
        let order = listed.order?;
        (order.key.cid == key.cid && order.key.instrument == key.instrument)
            .then_some((order, listed.amend_pending))
    });
    match found {
        Some((order, false)) => VenueOrderStatus::Live(Box::new(Order {
            key: key.clone(),
            ..order
        })),
        Some((_, true)) => {
            debug!(
                cid = %key.cid,
                "IBKR lists the order with an amend it has not validated yet"
            );
            VenueOrderStatus::Unknown
        }
        None => VenueOrderStatus::Unknown,
    }
}

/// The open order IB lists as `data`, with `status`, the status IB lists after it, or `None` when
/// it is not in a registered contract or has ended.
///
/// An order is named by the client order id it was placed with: the one this client tracks it
/// under, or else its order reference, which carries the id ([`order::order_ref`]). Its terms are
/// read back by [`order::order_shape_from_ib`] as IB lists them, with a good-till-date that names
/// no zone read in `session_zone`; an order this client tracks whose terms do not read back keeps
/// the terms held for it, as does one IB lists with terms it has not validated yet
/// ([`order::states_unvalidated_terms`]), marked [`amend_pending`](ListedOpenOrder::amend_pending)
/// when those differ from the held ones. The order is stamped `now`.
///
/// The report states none of the terms (see [`OrderReport`]'s producer obligations): the listing
/// is read on another thread than the account stream, so its stamp does not order it against the
/// stream's reports. IB copies the listing onto the account stream, which states them.
/// An order named by its reference that this client does not track,
/// such as one placed before a restart, is adopted: tracked from then on under that id, so its
/// fills and status reach the account stream and it can be cancelled.
///
/// An order without a reference, such as one placed by an earlier version of this client, is named
/// by its IB order id, which is not an id it was placed with, so it is not
/// [exact](ListedOpenOrder::is_exact). So is one whose reference names another order this client
/// tracks, under that id or its IB order id, which cannot be adopted. Nor is one IB listed without
/// its status, whose fill is the order's own figure, which IB leaves zero.
fn open_order_from_listing(
    data: &ibapi::orders::OrderData,
    status: Option<&ibapi::orders::OrderStatus>,
    contracts: &ContractRegistry,
    order_ids: &OrderIdMap,
    session_zone: Option<&TimeZone>,
    now: Timestamp,
) -> Option<ListedOpenOrder> {
    let ib_id = data.order.order_id;
    let instrument = contracts.get_name_by_con_id(data.contract.contract_id)?;

    // IB can still list an order that has just ended.
    let state = status.map_or(&data.order_state.status, |status| &status.status);
    if state.is_terminal() {
        debug!(
            ib_order_id = ib_id,
            ?state,
            "Listed open order has ended, skipping"
        );
        return None;
    }
    // The status carries the fill. Without one, the order's own figure, which IB may leave zero.
    let filled = status.map_or(data.order.filled_quantity, |status| status.filled);
    let filled = try_decimal_or_warn(filled, format_args!("filled quantity of order {ib_id}"))
        .unwrap_or(Decimal::ZERO);
    let order_ref = (!data.order.order_ref.is_empty())
        .then(|| ClientOrderId::new(data.order.order_ref.as_str()));

    // The order this client tracks under IB order id `ib_id`, unless that id now names another:
    // IB numbers orders per API client and reuses the numbers across sessions.
    let tracked = order_ids
        .get_client_id_and_context(ib_id)
        .filter(|(cid, ctx)| {
            ctx.instrument == instrument && order_ref.as_ref().is_none_or(|r| r == cid)
        });
    let mut amend_pending = false;
    let (cid, ctx, named_as_placed) = match tracked {
        Some((cid, held)) => {
            let listed = held
                .with_terms_of(&data.order, session_zone)
                .unwrap_or_else(|reason| {
                    debug!(
                        ib_order_id = ib_id,
                        %cid,
                        %reason,
                        "Listed IBKR order's terms cannot be read back, reporting the terms held"
                    );
                    held.clone()
                });
            if order::states_unvalidated_terms(state) {
                amend_pending = !listed.same_terms(&held);
                (cid, held, true)
            } else {
                (cid, listed, true)
            }
        }
        None => {
            let shape = match order::order_shape_from_ib(&data.order, session_zone) {
                Ok(shape) => shape,
                Err(reason) => {
                    warn!(
                        ib_order_id = ib_id,
                        %instrument,
                        %reason,
                        "Open IBKR order cannot be read back, leaving it out"
                    );
                    return Some(ListedOpenOrder {
                        instrument,
                        order: None,
                        named_as_placed: false,
                        paired_with_status: status.is_some(),
                        amend_pending: false,
                    });
                }
            };
            let ctx = OrderContext {
                instrument: instrument.clone(),
                side: order::action_to_side(&data.order.action),
                price: shape.price,
                quantity: parse_decimal_or_warn(data.order.total_quantity, "total_quantity"),
                kind: shape.kind,
                time_in_force: shape.time_in_force,
                algo: IbAlgoFields::of_ib_order(&data.order),
            };
            match order_ref {
                Some(cid) if adopt_listed_order(order_ids, &cid, ib_id, &ctx) => (cid, ctx, true),
                // Not trackable under its id, which names another order here, so not reported
                // under it either: two orders would share it.
                Some(_) | None => (ClientOrderId::new(format_smolstr!("{ib_id}")), ctx, false),
            }
        }
    };

    Some(ListedOpenOrder {
        instrument,
        order: Some(Order {
            key: OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: ctx.instrument,
                strategy: StrategyId::unknown(),
                cid,
            },
            side: ctx.side,
            price: ctx.price,
            quantity: ctx.quantity,
            kind: ctx.kind,
            time_in_force: ctx.time_in_force,
            state: Open::new(
                VenueOrderId::Assigned(execution::ib_order_id(ib_id)),
                now,
                filled,
            ),
        }),
        named_as_placed,
        paired_with_status: status.is_some(),
        amend_pending,
    })
}

/// The open orders of an account snapshot, by instrument, each instrument's with whether they are
/// all of its open orders.
#[derive(Debug)]
struct SnapshotOrders {
    by_instrument: fnv::FnvHashMap<InstrumentNameExchange, (Vec<UnindexedOrderSnapshot>, bool)>,
    /// Whether the listing was read to its end, so an instrument it shows no order on has none.
    read: bool,
}

impl SnapshotOrders {
    /// The orders of `listed`, the listing read, or `None` when it could not be read.
    ///
    /// An instrument's orders are complete when each of them was read back
    /// [exactly](ListedOpenOrder::is_exact): IB lists every open order of the account, unpaged,
    /// so only one this client cannot name as placed, or read back, can be missing from them.
    fn new(listed: Option<Vec<ListedOpenOrder>>) -> Self {
        let read = listed.is_some();
        let mut by_instrument = fnv::FnvHashMap::default();
        for listed in listed.into_iter().flatten() {
            let exact = listed.is_exact();
            let (orders, complete): &mut (Vec<_>, bool) = by_instrument
                .entry(listed.instrument)
                .or_insert_with(|| (Vec::new(), true));
            *complete &= exact;
            if let Some(order) = listed.order {
                orders.push(order.into());
            }
        }
        Self {
            by_instrument,
            read,
        }
    }

    /// The instruments with an open order.
    fn instruments(&self) -> impl Iterator<Item = &InstrumentNameExchange> {
        self.by_instrument.keys()
    }

    /// Take `instrument`'s orders, and whether they are complete.
    fn take(&mut self, instrument: &InstrumentNameExchange) -> (Vec<UnindexedOrderSnapshot>, bool) {
        self.by_instrument
            .remove(instrument)
            .unwrap_or_else(|| (Vec::new(), self.read))
    }

    /// The instruments not yet taken, with their orders.
    fn into_rest(
        self,
    ) -> impl Iterator<Item = (InstrumentNameExchange, (Vec<UnindexedOrderSnapshot>, bool))> {
        self.by_instrument.into_iter()
    }
}

/// The client order ids of this API client's orders in an open-orders listing, for the account
/// stream's check of how the orders it holds as live ended: each order's reference, or else the
/// id this client tracks it under.
///
/// Unlike [`open_orders_from_listing`], nothing is read back or adopted, and an order IB lists
/// with a status that has ended is kept. IB's completed orders may not list it yet, and its end
/// reaches the account stream as that status, so the check need not look it up.
fn listed_cids(
    listing: impl IntoIterator<Item = ibapi::orders::Orders>,
    api_client_id: i32,
    order_ids: &OrderIdMap,
) -> fnv::FnvHashSet<ClientOrderId> {
    listing
        .into_iter()
        .filter_map(|item| match item {
            ibapi::orders::Orders::OpenOrder(data) if data.order.client_id == api_client_id => {
                if data.order.order_ref.is_empty() {
                    order_ids.get_client_id(data.order.order_id)
                } else {
                    Some(ClientOrderId::new(data.order.order_ref.as_str()))
                }
            }
            _ => None,
        })
        .collect()
}

/// Record the amend IB made to the order `key`, IB order `ib_order_id`, which IB now states as
/// `stated` and which is `open`: the known-live set holds its new quantity, which a fill is
/// measured against, and the order id map its new terms, which a later amend is built from.
/// Returns the amend's answer.
fn record_made_amend(
    known_live: &SharedKnownLiveOrders,
    order_ids: &OrderIdMap,
    key: &crate::order::UnindexedOrderKey,
    ib_order_id: i32,
    stated: OrderContext,
    open: Open,
) -> Amended {
    known_live
        .lock()
        .live(key, stated.quantity, stated.kind, &open);
    let made = Amended::new(open, stated.price, stated.quantity, stated.kind, None);
    order_ids.restate(ib_order_id, &key.cid, stated);
    made
}

/// Hold each order of `listed` named by the client order id it was placed with as live, for the
/// account stream's check of how it ended if the stream misses its end. One named by its IB order
/// id could not be looked up by it once ended.
fn remember_listed(known: &SharedKnownLiveOrders, listed: &[ListedOpenOrder]) {
    let mut known = known.lock();
    for listed in listed.iter().filter(|listed| listed.named_as_placed) {
        if let Some(order) = &listed.order {
            known.live(&order.key, order.quantity, order.kind, &order.state);
        }
    }
}

/// Track the listed open order `ib_id` under `cid`, the id its order reference carries, unless
/// either already names an order here. Returns whether it is tracked.
fn adopt_listed_order(
    order_ids: &OrderIdMap,
    cid: &ClientOrderId,
    ib_id: i32,
    ctx: &OrderContext,
) -> bool {
    match order_ids.adopt(cid.clone(), ib_id, ctx.clone()) {
        Ok(()) => {
            info!(
                ib_order_id = ib_id,
                %cid,
                instrument = %ctx.instrument,
                "Adopted an open IBKR order this client did not track"
            );
            true
        }
        Err(refused) => {
            warn!(
                ib_order_id = ib_id,
                %cid,
                reason = %refused,
                "Listed IBKR order cannot be tracked under its client order id; listing it under \
                 its IB order id"
            );
            false
        }
    }
}

/// How long after a good-till-date order's expiry a cancellation is still read as the expiry,
/// rather than as a cancellation before it: IB's clock and this host's differ, and the status
/// takes time to arrive.
const GTD_EXPIRY_TOLERANCE: SignedDuration = SignedDuration::from_secs(5);

/// When the status that ended an order came: a `Cancelled` means different things at each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusSeen {
    /// As the order was placed: seen on the placement subscription, or on the account stream for
    /// an order whose placement had not answered, or answered that IB ended it then
    /// ([`OrderIdMap::remove_ended`]). A day order cannot have reached its end of day then.
    AtPlacement,
    /// At any point in the order's life: on the account stream or in a read of ended orders.
    Later,
}

/// Whether an order IB reports `Cancelled` at `at` expired rather than was cancelled: a cancel of
/// it was not requested through this client (`user_cancel`), and it is a day order seen ending on
/// the account stream or in a read of ended orders, or a good-till-date order at or past its
/// expiry, give or take [`GTD_EXPIRY_TOLERANCE`]. An order of any other time in force, or a day
/// order IB ends as it is placed, was cancelled by the broker or the exchange.
fn cancelled_at_expiry(
    user_cancel: bool,
    time_in_force: &TimeInForce,
    at: Timestamp,
    seen: StatusSeen,
) -> bool {
    !user_cancel
        && match time_in_force {
            TimeInForce::GoodUntilEndOfDay => seen == StatusSeen::Later,
            TimeInForce::GoodTillDate { expiry } => at + GTD_EXPIRY_TOLERANCE >= *expiry,
            _ => false,
        }
}

/// The answer to a cancel IB accepted: cancelled at the account's request. IB's cancel call
/// returns no filled quantity, so it is unknown here; the order statuses that follow report it.
fn cancel_accepted(ib_order_id: i32, time_exchange: Timestamp) -> Cancelled {
    Cancelled::new(
        OrderId::new(format_smolstr!("{ib_order_id}")),
        time_exchange,
        None,
    )
    .with_reason(Some(EndReason::Requested))
}

/// Build an Order from IB OrderStatus using stored OrderContext.
///
/// # IBKR Status Mapping
///
/// | `OrderStatusKind`                           | → OrderState         | Rationale                                   |
/// |---------------------------------------------|----------------------|---------------------------------------------|
/// | `Inactive`                                  | OpenFailed(Rejected) | Order blocked by validation/margin/exchange |
/// | `Cancelled`                                 | Cancelled or Expired | See differentiation logic below             |
/// | `Filled`                                    | FullyFilled          | Order fully executed                        |
/// | `Submitted`/`PreSubmitted`/`PendingSubmit`  | Active(Open)         | Order working on exchange                   |
/// | `ApiPending`/`PendingCancel`/`ApiCancelled` | Active(Open)         | Transitional; await a confirmed terminal    |
/// | `Unknown(raw)`                              | Active(Open) + warn  | Unmodelled status; stream is authoritative  |
///
/// The match is exhaustive over `OrderStatusKind` (no wildcard), so a new ibapi
/// *variant* becomes a compile error rather than a silent `Active(Open)`.
///
/// Since ibapi 4.0 a new TWS *status string* no longer reaches that guard: it
/// decodes to `OrderStatusKind::Unknown(raw)` instead of failing the whole
/// subscription with `Error::Parse`. This function handles that variant
/// explicitly and logs it at `warn!`, so an unrecognised status is observable
/// rather than silent — but it is no longer a compile error.
///
/// # Cancelled vs Expired Differentiation
///
/// IBKR sends `"Cancelled"` status for both user-initiated cancellation and
/// time-based expiration. We differentiate using:
///
/// 1. If order ID is in `pending_cancels` (set by `cancel_order`) → `Cancelled`
/// 2. Else if `time_in_force == GoodUntilEndOfDay` → `Expired` (DAY order expired), unless `seen`
///    is [`StatusSeen::AtPlacement`]: the order ended as it was placed (the stream learns this
///    from [`OrderIdMap::remove_ended`]), so it was cancelled, as the placement answers it
/// 3. Else if `time_in_force` is `GoodTillDate` and its expiry has passed, give or take
///    [`GTD_EXPIRY_TOLERANCE`] → `Expired`
/// 4. Else → `Cancelled` (broker-initiated or external cancellation)
///
/// # Known Limitation
///
/// If the broker cancels a DAY order before market close (e.g., insufficient margin),
/// or a GTD order is cancelled outside this client, as in TWS, within
/// [`GTD_EXPIRY_TOLERANCE`] of its expiry, it will be misclassified as `Expired`. This
/// is rare and acceptable given the alternative (forking ibapi to preserve order_id in
/// error callbacks).
///
/// # Time
///
/// The state is stamped `now`, this host's time when the status is converted (see
/// [`OrderClock`]): IB's `OrderStatus` carries no time of its own.
fn make_order_from_status(
    status: &ibapi::orders::OrderStatus,
    client_id: ClientOrderId,
    ctx: &OrderContext,
    pending_cancels: &PendingCancels,
    now: Timestamp,
    seen: StatusSeen,
) -> Order<ExchangeId, InstrumentNameExchange, OrderState<AssetNameExchange, InstrumentNameExchange>>
{
    let state = order_state_from_status(
        status,
        ctx.quantity,
        &ctx.time_in_force,
        |ib_id| pending_cancels.remove(ib_id),
        seen,
        now,
    );

    Order {
        key: OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: ctx.instrument.clone(),
            strategy: StrategyId::unknown(),
            cid: client_id,
        },
        side: ctx.side,
        price: ctx.price,
        quantity: ctx.quantity,
        kind: ctx.kind,
        time_in_force: ctx.time_in_force,
        state,
    }
}

/// Settle the placing mark of order `ib_order_id` ([`OrderIdMap::register_placing`]) once its
/// placement came to `placed`.
///
/// An order IB ended as it was placed ([`Placed::Ended`]) frees its client order id at once, as it
/// has ended and the id may be reused, but its IB order id's entry stays, still marked: its
/// executions and commissions may still arrive on the stream, and the stream's report of the
/// order's end removes the entry and reads the status as the placement does, whichever reads it
/// first. Any other answer clears the mark, so the order's later end is read as any order's.
fn settle_placement(
    order_ids: &OrderIdMap,
    ib_order_id: i32,
    placed: &Result<Placed, OrderError<AssetNameExchange, InstrumentNameExchange>>,
) {
    match placed {
        Ok(Placed::Ended(_)) => order_ids.release_ended_at_placement(ib_order_id),
        Ok(Placed::Working(_) | Placed::Unresolved) | Err(_) => {
            order_ids.placement_answered(ib_order_id);
        }
    }
}

/// The state an order IB ended as it was placed ([`PlacementOutcome::Cancelled`]) is answered
/// with: the one the account stream gives the same status ([`order_state_from_status`]) for an
/// order its placement had not answered, so a day order is `Cancelled`, not `Expired`, as it cannot
/// have reached its end of day. [`settle_placement`] frees the order's client order id.
///
/// A cancel this client sent while the order was placing makes the answer `Requested` only if the
/// stream has not already reported the end: the stream's report removes the cancel, so the two
/// can then differ on the reason, never on the state.
fn ended_at_placement(
    status: &ibapi::orders::OrderStatus,
    quantity: Decimal,
    time_in_force: &TimeInForce,
    pending_cancels: &PendingCancels,
    now: Timestamp,
) -> OrderState<AssetNameExchange, InstrumentNameExchange> {
    order_state_from_status(
        status,
        quantity,
        time_in_force,
        |ib_id| pending_cancels.contains(ib_id),
        StatusSeen::AtPlacement,
        now,
    )
}

/// The [`OrderState`] IB's `status` reports for an order of `quantity` placed with
/// `time_in_force`, as [`make_order_from_status`] maps it: shared with the placement answer
/// ([`ended_at_placement`]), so an order IB ends at once is reported alike by the placement and by
/// the account stream, which passes the `seen` the order's entry was marked with.
///
/// `cancel_requested` says, for a `Cancelled` status only, whether this client sent a cancel of
/// the IB order id it is given: the account stream removes the order's [`PendingCancels`] entry
/// there, while the placement only reads it, leaving it for the stream's report of the same end.
fn order_state_from_status(
    status: &ibapi::orders::OrderStatus,
    quantity: Decimal,
    time_in_force: &TimeInForce,
    cancel_requested: impl FnOnce(i32) -> bool,
    seen: StatusSeen,
    now: Timestamp,
) -> OrderState<AssetNameExchange, InstrumentNameExchange> {
    use ibapi::orders::OrderStatusKind;

    let ib_id = status.order_id;
    let order_id = execution::ib_order_id(ib_id);

    // `None` when IB reports a fill that is not a number, so that an ended order does not report
    // an unknown fill as zero.
    let reported_fill = try_decimal_or_warn(
        status.filled,
        format_args!("status.filled of order {ib_id}"),
    );
    // A live order's fill only grows, so an unknown one reads as nothing filled until IB reports
    // more.
    let filled_qty = reported_fill.unwrap_or(Decimal::ZERO);
    match status.status {
        OrderStatusKind::Inactive => {
            // "Inactive" means the order was accepted by IB but is not working:
            // validation failure, margin issue, exchange closed, share location hold.
            // This is a placement failure, not a cancellation.
            OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                "IB status: Inactive (order blocked by validation/margin/exchange)".into(),
            )))
        }
        OrderStatusKind::Cancelled => {
            let requested = cancel_requested(ib_id);
            if cancelled_at_expiry(requested, time_in_force, now, seen) {
                OrderState::inactive(Expired::new(order_id, now, reported_fill))
            } else {
                // IB names no cause in the status, so only a cancel this client sent has one here;
                // the account stream's reader adds one IB gives in the 202 after it (`forward`).
                let reason = requested.then_some(EndReason::Requested);
                OrderState::inactive(
                    Cancelled::new(order_id, now, reported_fill).with_reason(reason),
                )
            }
        }
        OrderStatusKind::Filled => {
            // A filled order filled its whole quantity, whether or not IB's figure parsed.
            let filled_qty = reported_fill.unwrap_or(quantity);
            OrderState::fully_filled(Filled::new(order_id, now, filled_qty, None))
        }
        // Working states (Submitted/PreSubmitted/PendingSubmit) and the
        // transitional ones (ApiPending/PendingCancel/ApiCancelled) are reported
        // as active/Open until a confirmed Cancelled/Inactive/Filled arrives.
        // ApiCancelled is deliberately NOT treated as terminal here: it precedes
        // a confirmed Cancelled, whose event reaps the order-id mapping (or
        // clear_stale does), mirroring the account_stream `is_terminal` guard.
        // Enumerated explicitly so a future ibapi variant fails to compile rather
        // than silently defaulting to Open.
        OrderStatusKind::Submitted
        | OrderStatusKind::PreSubmitted
        | OrderStatusKind::PendingSubmit
        | OrderStatusKind::ApiPending
        | OrderStatusKind::PendingCancel
        | OrderStatusKind::ApiCancelled => {
            OrderState::active(Open::new(VenueOrderId::Assigned(order_id), now, filled_qty))
        }
        // A status string ibapi does not model. Upstream declines to classify
        // it — `is_active()` and `is_terminal()` are both false — and so do we:
        // report it active/Open so the order-id mapping is retained and the
        // account stream can still resolve the order's real state. The
        // alternative, treating it as a rejection, would drop the mapping for
        // an order that may well be live in the market and discard its
        // executions and commissions. An order that is in fact dead and left
        // Open here is reaped by `OrderIdMap::clear_stale`.
        OrderStatusKind::Unknown(ref raw) => {
            warn!(
                ib_id,
                status = raw.as_str(),
                "unmodelled IBKR order status; treating as live, account \
                 stream is authoritative"
            );
            OrderState::active(Open::new(VenueOrderId::Assigned(order_id), now, filled_qty))
        }
    }
}

pub use execution::parse_ib_timestamp;

impl BracketOrderClient for IbkrClient {
    async fn open_bracket_order(
        &self,
        request: UnifiedBracketOrderRequest<ExchangeId, &InstrumentNameExchange>,
    ) -> UnifiedBracketOrderResult {
        let ibkr_request = BracketOrderRequest {
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            parent_cid: request.key.cid.clone(),
            side: request.state.side,
            quantity: request.state.quantity,
            entry_price: request.state.entry_price,
            take_profit_price: request.state.take_profit_price,
            stop_loss_price: request.state.stop_loss_price,
            time_in_force: request.state.time_in_force,
        };

        let result = self.open_bracket_order(ibkr_request).await;

        UnifiedBracketOrderResult::with_all_legs(
            result.parent,
            result.take_profit,
            result.stop_loss,
        )
    }
}

/// Looks each order up in IB's listing of the account's completed orders, by the order reference
/// that carries the client order id it was placed with, so it finds an order this client placed
/// before a restart too. One listing is read per call, and, when an order ended cancelled or
/// expired, one read of the last seven days' executions for its fill.
///
/// A filled order is reported fully filled, without an average price; a cancelled or expired one
/// with the fill its executions show, which is nothing when they show none of it and the order
/// was placed through this client under five days ago, since the read then covers its whole life,
/// and otherwise unknown (`None`); a placement IB accepted and then rejected, or left `Inactive`,
/// as [`OpenFailed`](crate::order::state::InactiveOrderState::OpenFailed). A cancelled order is
/// reported expired by the rule [`ExecutionClient::account_stream`] applies. An order IB lists
/// under no client order id, such as one entered in TWS, cannot be found.
///
/// IB lists the orders completed before a Gateway restart under API client id 0, so a completed
/// order is matched by its client order id whichever of this client's id and 0 it is listed
/// under. Client order ids must therefore be unique across the API clients on the account.
///
/// When IB lists several completed orders under one id, the one that completed last is reported.
/// One that completed more than 5 seconds before this client began tracking the order now under
/// that id is an earlier order's, under a reused id, and the order is not reported ended, with a
/// warning: should IB's clock lag this host's by more, an order that did end is held as live.
///
/// The account stream runs the same lookup itself after a gap in event delivery; see
/// [`ExecutionClient::account_stream`].
///
/// # Errors
///
/// As each [account read](crate::client::ibkr#account-read-errors).
impl OrderStatusClient for IbkrClient {
    async fn fetch_ended_orders(
        &self,
        orders: &[crate::order::UnindexedOrderKey],
    ) -> Result<Vec<crate::order::UnindexedInactiveOrder>, UnindexedClientError> {
        if orders.is_empty() {
            return Ok(Vec::new());
        }
        let orders = orders.to_vec();
        let client = self.client.clone();
        let listings = self.listings.clone();
        let contracts = self.contracts.clone();
        let order_ids = self.order_ids.clone();
        let pending_cancels = self.pending_cancels.clone();
        let earlier_completions = self.earlier_completions.clone();
        let clock = self.clock.clone();
        let session_zone = self.session_zone.clone();
        tokio::task::spawn_blocking(move || {
            let reader = ended_orders::EndedOrderReader::new(
                &client,
                &listings,
                &contracts,
                &order_ids,
                &pending_cancels,
                &earlier_completions,
                &clock,
                session_zone,
            );
            // Each lookup is answered from listings read on this thread, so the futures are
            // ready at once and nothing awaits the runtime.
            futures::executor::block_on(crate::client::order_recovery::fetch_ended_by_key(
                &orders,
                |key| std::future::ready(reader.lookup(&key)),
            ))
        })
        .await
        .map_err(|e| UnindexedClientError::TaskFailed(format!("task join: {e}")))?
    }

    /// As the provided method reads it, but an order IB lists with an amend it has not validated
    /// yet (`PendingSubmit` or `ApiPending` with terms other than those this client holds) is
    /// [`VenueOrderStatus::Unknown`]: IB may still refuse the amend, so neither its terms nor the
    /// held ones are known to be the order's. The caller asks again.
    async fn fetch_order_status(
        &self,
        key: &crate::order::UnindexedOrderKey,
    ) -> Result<VenueOrderStatus, UnindexedClientError> {
        let ended = self.fetch_ended_orders(std::slice::from_ref(key)).await?;
        if let Some(status) = crate::client::ended_status(key, ended) {
            return Ok(status);
        }
        let listed = self
            .list_open_orders(std::slice::from_ref(&key.instrument))
            .await?;
        Ok(status_from_listing(key, listed))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod instrument_check_tests {
    use super::*;
    use ibapi::contracts::Contract;

    fn stock(symbol: &str, contract_id: i32) -> Contract {
        let mut contract = Contract::stock(symbol).build();
        contract.contract_id = contract_id;
        contract
    }

    /// A registry with `AAPL` registered in both directions.
    fn registry() -> ContractRegistry {
        let contracts = ContractRegistry::new();
        contracts
            .register(InstrumentNameExchange::from("AAPL"), stock("AAPL", 265598))
            .unwrap();
        contracts
    }

    fn names(names: &[&str]) -> Vec<InstrumentNameExchange> {
        names
            .iter()
            .copied()
            .map(InstrumentNameExchange::from)
            .collect()
    }

    /// The instrument and reason `check_instruments` refused with.
    fn refused(contracts: &ContractRegistry, instruments: &[&str]) -> (String, String) {
        match check_instruments(contracts, &names(instruments)) {
            Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(instrument, reason))) => {
                (instrument.to_string(), reason)
            }
            other => panic!("expected InstrumentInvalid, got {other:?}"),
        }
    }

    #[test]
    fn an_instrument_registered_in_both_directions_passes() {
        let contracts = registry();
        assert!(check_instruments(&contracts, &names(&["AAPL"])).is_ok());
        assert!(check_instruments(&contracts, &[]).is_ok());
    }

    #[test]
    fn an_unregistered_or_miscased_instrument_is_refused() {
        let contracts = registry();
        for name in ["MSFT", "aapl", ""] {
            let (instrument, reason) = refused(&contracts, &[name]);
            assert_eq!(instrument, name);
            assert!(
                reason.contains("not in this client's contract registry"),
                "{reason}"
            );
        }
    }

    #[test]
    fn the_first_instrument_that_cannot_be_matched_is_named() {
        let contracts = registry();
        assert_eq!(refused(&contracts, &["AAPL", "nope", "MSFT"]).0, "nope");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod contract_config_tests {
    use super::*;
    use contract::ContractConfigError as E;

    /// A `ContractConfig` with every optional field present, so individual tests
    /// can null out exactly the field under test.
    fn full_config(security_type: &str) -> ContractConfig {
        ContractConfig {
            name: "TEST".to_string(),
            symbol: "AAPL".to_string(),
            security_type: security_type.to_string(),
            exchange: "SMART".to_string(),
            currency: "USD".to_string(),
            last_trade_date: Some("20260116".to_string()),
            strike: Some(150.0),
            right: Some("C".to_string()),
        }
    }

    #[test]
    fn stk_and_cash_ignore_option_fields() {
        // STK/CASH never read last_trade_date/strike/right, so absence is fine.
        let mut stk = full_config("STK");
        stk.last_trade_date = None;
        stk.strike = None;
        stk.right = None;
        assert!(stk.to_contract().is_ok());

        let mut cash = full_config("CASH");
        cash.last_trade_date = None;
        cash.strike = None;
        cash.right = None;
        assert!(cash.to_contract().is_ok());
    }

    #[test]
    fn valid_fut_and_opt_build() {
        assert!(full_config("FUT").to_contract().is_ok());
        assert!(full_config("OPT").to_contract().is_ok());
    }

    #[test]
    fn opt_missing_right_is_error_not_silent_call() {
        let mut cfg = full_config("OPT");
        cfg.right = None;
        assert_eq!(cfg.to_contract().unwrap_err(), E::MissingOptionRight);
    }

    #[test]
    fn opt_unrecognized_right_is_error() {
        let mut cfg = full_config("OPT");
        cfg.right = Some("X".to_string());
        assert_eq!(
            cfg.to_contract().unwrap_err(),
            E::UnrecognizedOptionRight {
                right: "X".to_string()
            }
        );
    }

    #[test]
    fn opt_missing_strike_is_error() {
        let mut cfg = full_config("OPT");
        cfg.strike = None;
        assert_eq!(cfg.to_contract().unwrap_err(), E::MissingStrike);
    }

    #[test]
    fn fut_and_opt_missing_last_trade_date_is_error() {
        let mut fut = full_config("FUT");
        fut.last_trade_date = None;
        assert_eq!(fut.to_contract().unwrap_err(), E::MissingLastTradeDate);

        let mut opt = full_config("OPT");
        opt.last_trade_date = None;
        assert_eq!(opt.to_contract().unwrap_err(), E::MissingLastTradeDate);
    }

    #[test]
    fn unknown_security_type_is_error_not_silent_stk() {
        let cfg = full_config("BOND");
        assert_eq!(
            cfg.to_contract().unwrap_err(),
            E::UnrecognizedSecurityType {
                security_type: "BOND".to_string()
            }
        );
    }

    fn ibkr_config(contracts: Vec<ContractConfig>) -> IbkrConfig {
        IbkrConfig::new("127.0.0.1", 4002, 1, "").with_contracts(contracts)
    }

    fn named(name: &str, security_type: &str) -> ContractConfig {
        ContractConfig {
            name: name.to_string(),
            ..full_config(security_type)
        }
    }

    #[test]
    fn validate_config_accepts_each_security_type_its_kind_takes() {
        let names = ["STOCK", "FX", "FUTURE", "OPTION"].map(InstrumentNameExchange::new);
        let instruments = [
            ClientInstrument::new(&names[0], InstrumentKindDiscriminant::Spot),
            ClientInstrument::new(&names[1], InstrumentKindDiscriminant::Spot),
            ClientInstrument::new(&names[2], InstrumentKindDiscriminant::Future),
            ClientInstrument::new(&names[3], InstrumentKindDiscriminant::Option),
        ];
        let config = ibkr_config(vec![
            named("STOCK", "STK"),
            named("FX", "CASH"),
            named("FUTURE", "FUT"),
            named("OPTION", "OPT"),
        ]);

        assert_eq!(IbkrClient::validate_config(&config, &instruments), Ok(()));
    }

    /// The disagreement the kind gate cannot see: a stock contract registered for an instrument
    /// the engine models as an option would route option orders as stock orders.
    #[test]
    fn validate_config_rejects_a_security_type_its_instrument_kind_contradicts() {
        let name = InstrumentNameExchange::new("AAPL-C150");
        let instruments = [ClientInstrument::new(
            &name,
            InstrumentKindDiscriminant::Option,
        )];
        let config = ibkr_config(vec![named("AAPL-C150", "STK")]);

        let error = IbkrClient::validate_config(&config, &instruments).unwrap_err();
        assert!(error.contains("AAPL-C150"), "{error}");
        assert!(error.contains("STK"), "{error}");
        assert!(error.contains("OPT"), "{error}");
    }

    /// `connect_sync` refuses an invalid entry only once connected; built through
    /// `ExecutionBuilder`, it fails the build before connecting. Every problem is reported, not just the first.
    #[test]
    fn validate_config_reports_every_invalid_or_contradicting_entry() {
        let name = InstrumentNameExchange::new("ES");
        let instruments = [ClientInstrument::new(
            &name,
            InstrumentKindDiscriminant::Future,
        )];
        let mut missing_date = named("NQ", "FUT");
        missing_date.last_trade_date = None;
        let config = ibkr_config(vec![named("ES", "STK"), missing_date]);

        let error = IbkrClient::validate_config(&config, &instruments).unwrap_err();
        assert!(error.contains("\"ES\""), "{error}");
        assert!(error.contains("\"NQ\""), "{error}");
    }

    /// Every (kind, security type) pair: accepted exactly where `security_types_of` lists it, and
    /// a kind this client cannot trade rejected whatever the type.
    #[test]
    fn validate_config_checks_every_kind_against_every_security_type() {
        use InstrumentKindDiscriminant as K;
        let accepted = [
            (K::Spot, "STK"),
            (K::Spot, "CASH"),
            (K::Future, "FUT"),
            (K::Option, "OPT"),
        ];
        let name = InstrumentNameExchange::new("X");
        for kind in [K::Spot, K::Perpetual, K::Future, K::Option, K::Cfd] {
            for security_type in ["STK", "CASH", "FUT", "OPT"] {
                let instruments = [ClientInstrument::new(&name, kind)];
                let config = ibkr_config(vec![named("X", security_type)]);
                assert_eq!(
                    IbkrClient::validate_config(&config, &instruments).is_ok(),
                    accepted.contains(&(kind, security_type)),
                    "{kind} with {security_type}"
                );
            }
        }
    }

    /// `security_types_of` is written separately from `to_contract`'s match, so a type added
    /// there must be added here too: an entry naming a type no kind lists fails every check.
    #[test]
    fn security_types_cover_every_type_to_contract_builds() {
        use InstrumentKindDiscriminant as K;
        let listed = [K::Spot, K::Perpetual, K::Future, K::Option, K::Cfd]
            .into_iter()
            .flat_map(security_types_of)
            .copied()
            .collect::<Vec<_>>();

        // Every type listed must be one `to_contract` can build.
        for security_type in &listed {
            assert!(
                full_config(security_type).to_contract().is_ok(),
                "{security_type}"
            );
        }

        // Every type `to_contract` builds must be listed. A `match` cannot be enumerated, so this
        // names them by hand, and a type added to `to_contract` must be added here as well.
        // `BOND` stands for a type it does not build.
        for security_type in ["STK", "CASH", "FUT", "OPT", "BOND"] {
            assert_eq!(
                full_config(security_type).to_contract().is_ok(),
                listed.contains(&security_type),
                "{security_type}"
            );
        }
    }

    /// A kind this client cannot trade is named as such, rather than as a mismatch with no
    /// security type to expect.
    #[test]
    fn validate_config_names_a_kind_this_client_cannot_trade() {
        let name = InstrumentNameExchange::new("X");
        let instruments = [ClientInstrument::new(
            &name,
            InstrumentKindDiscriminant::Perpetual,
        )];
        let config = ibkr_config(vec![named("X", "STK")]);

        let error = IbkrClient::validate_config(&config, &instruments).unwrap_err();
        assert!(error.contains("perpetual"), "{error}");
        assert!(error.contains("cannot trade"), "{error}");
    }

    /// A contract can also be registered later with `register_contract`, so neither side of an
    /// unmatched pair is an error here.
    #[test]
    fn validate_config_accepts_entries_and_instruments_without_a_counterpart() {
        let name = InstrumentNameExchange::new("MSFT");
        let instruments = [ClientInstrument::new(
            &name,
            InstrumentKindDiscriminant::Spot,
        )];
        let config = ibkr_config(vec![named("SOMETHING-ELSE", "OPT")]);

        assert_eq!(IbkrClient::validate_config(&config, &instruments), Ok(()));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod order_status_tests {
    use super::*;
    use crate::order::state::ActiveOrderState;
    use ibapi::orders::{OrderStatus, OrderStatusKind, PlaceOrder};

    #[test]
    fn an_accepted_cancel_is_answered_as_requested_with_its_fill_unknown() {
        let now = Timestamp::from_second(1_700_000_000).unwrap();
        let cancelled = cancel_accepted(42, now);
        assert_eq!(cancelled.id, OrderId::new("42"));
        assert_eq!(cancelled.time_exchange, now);
        assert_eq!(cancelled.filled_quantity, None);
        assert_eq!(cancelled.reason, Some(EndReason::Requested));
    }

    fn status(kind: OrderStatusKind, filled: f64) -> Result<PlaceOrder, ibapi::Error> {
        Ok(PlaceOrder::OrderStatus(OrderStatus {
            order_id: 42,
            status: kind,
            filled,
            ..OrderStatus::default()
        }))
    }

    fn ctx() -> OrderContext {
        OrderContext {
            instrument: InstrumentNameExchange::new("AAPL"),
            side: Side::Buy,
            price: Some(Decimal::from(150)),
            quantity: Decimal::from(10),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            algo: IbAlgoFields::default(),
        }
    }

    /// ibapi 4.0 preserves an unrecognised TWS status as
    /// `OrderStatusKind::Unknown(raw)` instead of failing the subscription with
    /// `Error::Parse`. Placement must treat it as live-but-indeterminate: the
    /// order exists, so the order-id mapping has to survive for the account
    /// stream to resolve it.
    #[test]
    fn unknown_status_is_held_pending_during_placement() {
        let events = vec![status(OrderStatusKind::Unknown("Reclassified".into()), 0.0)];

        match await_order_placement(events) {
            PlacementOutcome::HeldPending(reason) => {
                assert!(
                    reason.contains("Reclassified"),
                    "the raw status must reach the caller, got {reason:?}"
                );
            }
            other => panic!("expected HeldPending, got {other:?}"),
        }
    }

    /// Specifically *not* the `ApiPending` treatment. Falling through to the
    /// `PLACEMENT_STATUS_TIMEOUT` backstop yields `NoStatus`, which on the
    /// bracket path cancels all three legs — so an unrecognised status must
    /// produce a decision here rather than deferring to the timeout.
    #[test]
    fn unknown_status_does_not_fall_through_to_no_status() {
        let events = vec![status(OrderStatusKind::Unknown("Reclassified".into()), 0.0)];
        assert!(!matches!(
            await_order_placement(events),
            PlacementOutcome::NoStatus
        ));

        // ApiPending, by contrast, keeps waiting and exhausts the iterator.
        let events = vec![status(OrderStatusKind::ApiPending, 0.0)];
        assert!(matches!(
            await_order_placement(events),
            PlacementOutcome::NoStatus
        ));
    }

    /// ibapi fails an in-flight placement with a transport error the moment
    /// the socket drops. TWS may already hold the order, so it must stay
    /// trackable (`NoStatus` keeps the order-id mapping), not read as rejected.
    #[test]
    fn transport_loss_while_awaiting_placement_is_no_status() {
        for e in [
            ibapi::Error::ConnectionReset,
            ibapi::Error::Reconnecting,
            ibapi::Error::TwsLinkLost,
            ibapi::Error::ConnectionFailed,
            ibapi::Error::Shutdown,
            ibapi::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe)),
        ] {
            let label = e.to_string();
            assert!(
                matches!(
                    await_order_placement(vec![Err(e)]),
                    PlacementOutcome::NoStatus
                ),
                "{label} must leave the placement unresolved, not rejected"
            );
        }

        // A status that arrived before the drop still decides.
        let events = vec![
            status(OrderStatusKind::Submitted, 0.0),
            Err(ibapi::Error::ConnectionReset),
        ];
        assert!(matches!(
            await_order_placement(events),
            PlacementOutcome::Accepted { .. }
        ));
    }

    fn order_notice(code: i32, message: &str) -> Result<PlaceOrder, ibapi::Error> {
        Err(ibapi::Error::Notice(ibapi::notices::Notice {
            request_id: Some(42),
            code,
            message: message.to_string(),
            error_time: None,
            advanced_order_reject_json: None,
        }))
    }

    /// IBKR holds an order on 399 (until the session opens) and on 404 (while it locates shares
    /// for a short sale). Either way the order is live, so placement must not report it rejected.
    #[test]
    fn held_order_notices_are_held_pending_not_rejected() {
        // The notices below are built by hand, so pin the ibapi routing they stand for. Since
        // ibapi 6.2 a 404 is a warning, dropped before it reaches this code, so the placement
        // reads the order's status instead; the 404 case below guards a 404 that still arrives
        // as an error. Should a later ibapi make it an error again, it would end the placement
        // subscription as `Err(Error::Notice)`, and `INFORMATIONAL_ORDER_CODES`' account of it
        // would need revisiting.
        let held_for_locate = ibapi::notices::Notice {
            request_id: Some(42),
            code: 404,
            message: String::new(),
            error_time: None,
            advanced_order_reject_json: None,
        };
        assert_eq!(
            held_for_locate.category(),
            ibapi::notices::NoticeCategory::Warning
        );

        for (code, message) in [
            (
                399,
                "Order Message:\nSELL 100 AAPL NASDAQ.NMS\nYour order will not be placed at the \
                 exchange until 2026-10-12 09:30:00 US/Eastern.",
            ),
            (
                404,
                "Shares for this order are not immediately available for short sale. The order \
                 will be held while we attempt to locate the shares.",
            ),
        ] {
            match await_order_placement(vec![order_notice(code, message)]) {
                PlacementOutcome::HeldPending(reason) => assert!(
                    reason.starts_with(&format!("[{code}] ")),
                    "the code and text must reach the caller, got {reason:?}"
                ),
                other => panic!("expected HeldPending for {code}, got {other:?}"),
            }
        }
    }

    /// A notice that is not a known hold, such as a 201 rejection, still rejects the placement.
    #[test]
    fn other_order_notices_are_rejected() {
        let events = vec![order_notice(
            201,
            "Order rejected - reason:YOUR ORDER IS NOT ACCEPTED.",
        )];
        assert!(matches!(
            await_order_placement(events),
            PlacementOutcome::Rejected(reason) if reason.contains("[201]")
        ));
    }

    #[test]
    fn non_transport_error_while_awaiting_placement_is_rejected() {
        let events = vec![Err(ibapi::Error::InvalidArgument("boom".into()))];
        assert!(matches!(
            await_order_placement(events),
            PlacementOutcome::Rejected(reason) if reason.contains("boom")
        ));
    }

    /// How a failed send is classified, by whether ibapi wrote it and whether the same client can
    /// retry it.
    #[test]
    fn send_error_classifies_by_whether_the_request_was_written() {
        type Error = OrderError<AssetNameExchange, InstrumentNameExchange>;
        let io = || ibapi::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe));

        // Refused unwritten while ibapi restores the connection: transient.
        for e in [ibapi::Error::Reconnecting, ibapi::Error::TwsLinkLost] {
            let label = e.to_string();
            let error: Error = send_error(&e, "down".into());
            assert!(
                matches!(&error, OrderError::Connectivity(ConnectivityError::Socket(m)) if m == "down"),
                "{label}: {error:?}"
            );
            assert!(error.is_transient(), "{label}");
        }

        // Refused unwritten for any other reason: a refusal, which a retry repeats.
        for e in [
            ibapi::Error::InvalidArgument("no".into()),
            ibapi::Error::AlreadySubscribed,
        ] {
            let label = e.to_string();
            let error: Error = send_error(&e, "no".into());
            assert!(
                matches!(&error, OrderError::Rejected(ApiError::OrderRejected(m)) if m == "no"),
                "{label}: {error:?}"
            );
            assert!(!error.is_transient(), "{label}");
        }

        // Possibly written, on a connection ibapi is restoring: outcome unknown, transient.
        for e in [ibapi::Error::ConnectionReset, io()] {
            let label = e.to_string();
            let error: Error = send_error(&e, "cut".into());
            assert!(
                matches!(&error, OrderError::Connectivity(ConnectivityError::Socket(m)) if m == "cut"),
                "{label}: {error:?}"
            );
            assert!(error.is_transient(), "{label}");
            assert!(error.is_outcome_unknown(), "{label}");
        }
        let timeout: Error = send_error(&ibapi::Error::Timeout, "slow".into());
        assert_eq!(
            timeout,
            OrderError::Connectivity(ConnectivityError::Timeout)
        );

        // Possibly written, on a connection that will not come back: outcome unknown, and the
        // same client cannot retry it.
        for e in [ibapi::Error::Shutdown, ibapi::Error::ConnectionFailed] {
            let label = e.to_string();
            let error: Error = send_error(&e, "closed".into());
            assert!(
                matches!(&error, OrderError::Connectivity(ConnectivityError::Closed(m)) if m == "closed"),
                "{label}: {error:?}"
            );
            assert!(!error.is_transient(), "{label}");
            assert!(error.is_outcome_unknown(), "{label}");
            assert!(error.is_cancel_outcome_unknown(), "{label}");
        }
    }

    /// An open ibapi refused unwritten while it restores the connection was not placed. Every
    /// other send error is classified as for a cancel: one that may have been written, a
    /// `Shutdown` included, leaves the outcome unknown.
    #[test]
    fn open_send_error_reports_a_refused_send_as_not_placed() {
        type Error = OrderError<AssetNameExchange, InstrumentNameExchange>;
        for e in [ibapi::Error::Reconnecting, ibapi::Error::TwsLinkLost] {
            let label = e.to_string();
            let refused: Error = open_send_error(&e, "down".into());
            assert!(
                matches!(
                    &refused,
                    OrderError::NotPlaced(NotPlacedReason::NotSent(ConnectivityError::Socket(m))) if m == "down"
                ),
                "{label}: {refused:?}"
            );
            assert!(!refused.is_outcome_unknown(), "{label}");
            assert!(refused.is_transient(), "{label}");
        }

        let reset: Error = open_send_error(&ibapi::Error::ConnectionReset, "reset".into());
        assert!(
            matches!(&reset, OrderError::Connectivity(ConnectivityError::Socket(m)) if m == "reset")
        );
        assert!(
            reset.is_outcome_unknown(),
            "a write the drop cut off may have reached TWS"
        );

        let shutdown: Error = open_send_error(&ibapi::Error::Shutdown, "closed".into());
        assert!(
            matches!(&shutdown, OrderError::Connectivity(ConnectivityError::Closed(m)) if m == "closed")
        );
        assert!(
            shutdown.is_outcome_unknown(),
            "a closed socket fails a pending write with Shutdown"
        );

        let invalid: Error =
            open_send_error(&ibapi::Error::InvalidArgument("no".into()), "no".into());
        assert!(matches!(invalid, OrderError::Rejected(_)), "{invalid:?}");
    }

    /// A failed open forgets its IB order id, unless its outcome is unknown: TWS may hold the
    /// order, whose status and fills the mapping still routes.
    #[test]
    fn a_failed_open_keeps_its_ib_order_id_only_when_its_outcome_is_unknown() {
        let cid = ClientOrderId::new("failed-open");
        let failures: [(OrderError<AssetNameExchange, InstrumentNameExchange>, bool); 3] = [
            (
                OrderError::Connectivity(ConnectivityError::Socket("io".into())),
                true,
            ),
            (
                OrderError::NotPlaced(NotPlacedReason::NotSent(ConnectivityError::Socket(
                    "refused".into(),
                ))),
                false,
            ),
            (
                OrderError::Rejected(ApiError::OrderRejected("no".into())),
                false,
            ),
        ];
        for (error, kept) in failures {
            let order_ids = OrderIdMap::new();
            order_ids.register(cid.clone(), 7, ctx()).unwrap();
            release_failed_open(&order_ids, 7, &error);
            assert_eq!(order_ids.get_client_id(7).is_some(), kept, "{error:?}");
        }
    }

    /// Regression anchors: the statuses that were already decisive must keep
    /// their outcomes across the 4.0 migration.
    #[test]
    fn known_statuses_keep_their_placement_outcomes() {
        assert!(matches!(
            await_order_placement(vec![status(OrderStatusKind::Submitted, 0.0)]),
            PlacementOutcome::Accepted { .. }
        ));
        assert!(matches!(
            await_order_placement(vec![status(OrderStatusKind::Filled, 10.0)]),
            PlacementOutcome::Accepted { filled } if filled == 10.0
        ));
        assert!(matches!(
            await_order_placement(vec![status(OrderStatusKind::Inactive, 0.0)]),
            PlacementOutcome::Rejected(_)
        ));
        assert!(matches!(
            await_order_placement(vec![status(OrderStatusKind::Cancelled, 0.0)]),
            PlacementOutcome::Cancelled(ended) if ended.filled == 0.0
        ));
    }

    /// An order IB ends as `Cancelled` before reporting it working, as it does an immediate
    /// order's unfilled remainder, was placed: the placement answers it cancelled with what it
    /// filled, as the order stream reports the same status, not as a refusal. Its client order id
    /// is free at once; its IB order id's entry stays for its executions.
    #[test]
    fn an_immediate_order_cancelled_on_placement_answers_cancelled_with_its_fill() {
        use crate::order::state::InactiveOrderState;

        for (tif, filled, expected) in [
            (
                TimeInForce::ImmediateOrCancel,
                380.0,
                Some(Decimal::from(380)),
            ),
            (TimeInForce::ImmediateOrCancel, 0.0, Some(Decimal::ZERO)),
            (TimeInForce::FillOrKill, 0.0, Some(Decimal::ZERO)),
            // A day order cannot have reached its end of day as it is placed.
            (TimeInForce::GoodUntilEndOfDay, 0.0, Some(Decimal::ZERO)),
        ] {
            let PlacementOutcome::Cancelled(ended) =
                await_order_placement(vec![status(OrderStatusKind::Cancelled, filled)])
            else {
                panic!("{tif:?} {filled}: expected a cancelled placement");
            };
            let order_ids = OrderIdMap::new();
            let cid = ClientOrderId::new("cid-1");
            order_ids.register_placing(cid.clone(), 42, ctx()).unwrap();

            settle_placement(&order_ids, 42, &Ok(Placed::Ended(ended.clone())));
            let state = ended_at_placement(
                &ended,
                Decimal::from(582),
                &tif,
                &PendingCancels::new(),
                Timestamp::now(),
            );

            match state {
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    assert_eq!(cancelled.filled_quantity, expected, "{tif:?} {filled}");
                    assert_eq!(cancelled.id, OrderId::new("42"), "{tif:?} {filled}");
                    assert_eq!(cancelled.reason, None, "{tif:?} {filled}");
                }
                other => panic!("{tif:?} {filled}: expected Cancelled, got {other:?}"),
            }
            assert!(
                order_ids.live_order(&cid).is_none(),
                "{tif:?}: id still held"
            );
            assert_eq!(
                order_ids
                    .remove_ended(42)
                    .map(|(id, _, placing)| (id, placing)),
                Some((cid, true)),
                "{tif:?}: entry for executions dropped, or no longer marked placing"
            );
        }
    }

    /// Any placement answer but an end at placement clears the order's placing mark, and the
    /// order keeps its client order id.
    #[test]
    fn a_placement_answered_otherwise_clears_the_mark_and_keeps_the_id() {
        let answers: [Result<Placed, OrderError<AssetNameExchange, InstrumentNameExchange>>; 3] = [
            Ok(Placed::Working(Decimal::ZERO)),
            Ok(Placed::Unresolved),
            Err(OrderError::Rejected(ApiError::OrderRejected(
                "refused".into(),
            ))),
        ];
        for (index, answer) in answers.iter().enumerate() {
            let order_ids = OrderIdMap::new();
            let cid = ClientOrderId::new("cid-1");
            order_ids.register_placing(cid.clone(), 42, ctx()).unwrap();

            settle_placement(&order_ids, 42, answer);

            assert!(order_ids.live_order(&cid).is_some(), "answer {index}");
            assert_eq!(
                order_ids.remove_ended(42).map(|(_, _, placing)| placing),
                Some(false),
                "answer {index}"
            );
        }
    }

    /// A good-till-date order placed at or past its expiry and ended at once expired.
    #[test]
    fn a_good_till_date_order_ended_on_placement_past_its_expiry_expired() {
        let ended = OrderStatus {
            order_id: 42,
            status: OrderStatusKind::Cancelled,
            ..OrderStatus::default()
        };
        let now = Timestamp::now();

        let state = ended_at_placement(
            &ended,
            Decimal::from(5),
            &TimeInForce::GoodTillDate {
                expiry: now - SignedDuration::from_mins(1),
            },
            &PendingCancels::new(),
            now,
        );

        assert!(
            matches!(
                state,
                OrderState::Inactive(crate::order::state::InactiveOrderState::Expired(_))
            ),
            "{state:?}"
        );
    }

    /// A cancel this client sent for an order IB ends as it is placed makes the placement's answer
    /// requested, and stays recorded for the account stream's report of the same end, which
    /// removes it.
    #[test]
    fn a_placement_ended_after_a_cancel_was_sent_is_requested_and_leaves_it_for_the_stream() {
        let ended = OrderStatus {
            order_id: 42,
            status: OrderStatusKind::Cancelled,
            ..OrderStatus::default()
        };
        let pending_cancels = PendingCancels::new();
        pending_cancels.insert(42);

        let state = ended_at_placement(
            &ended,
            Decimal::from(5),
            &TimeInForce::GoodUntilEndOfDay,
            &pending_cancels,
            Timestamp::now(),
        );

        match state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.reason, Some(EndReason::Requested));
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
        assert!(pending_cancels.contains(42));
    }

    /// An unmodelled status must not be reported as terminal. Treating it as a
    /// rejection would drop the order-id mapping for an order that may well be
    /// live in the market, discarding its executions and commissions.
    #[test]
    fn unknown_status_maps_to_active_open() {
        let raw = OrderStatus {
            order_id: 42,
            status: OrderStatusKind::Unknown("Reclassified".into()),
            filled: 3.0,
            ..OrderStatus::default()
        };

        let order = make_order_from_status(
            &raw,
            ClientOrderId::new("cid-1"),
            &ctx(),
            &PendingCancels::new(),
            Timestamp::now(),
            StatusSeen::Later,
        );

        assert!(
            matches!(order.state, OrderState::Active(_)),
            "unmodelled status must stay active, got {:?}",
            order.state
        );
    }

    /// A cancelled order carries what IB reports filled, and a fill that is not a number stays
    /// unknown rather than reading as zero; a filled order filled its whole quantity regardless.
    #[test]
    fn an_ended_status_carries_its_fill_or_none() {
        let ended = |status: OrderStatusKind, filled: f64| {
            let raw = OrderStatus {
                order_id: 42,
                status,
                filled,
                ..OrderStatus::default()
            };
            make_order_from_status(
                &raw,
                ClientOrderId::new("cid-1"),
                &ctx(),
                &PendingCancels::new(),
                Timestamp::now(),
                StatusSeen::Later,
            )
            .state
        };
        let cancelled_fill = |state: OrderState<_, _>| match state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                cancelled.filled_quantity
            }
            other => panic!("expected Cancelled, got {other:?}"),
        };

        assert_eq!(
            cancelled_fill(ended(OrderStatusKind::Cancelled, 3.0)),
            Some(Decimal::from(3))
        );
        assert_eq!(
            cancelled_fill(ended(OrderStatusKind::Cancelled, f64::NAN)),
            None
        );
        assert!(matches!(
            ended(OrderStatusKind::Filled, f64::NAN),
            OrderState::Inactive(crate::order::state::InactiveOrderState::FullyFilled(Filled { filled_quantity, .. }))
                if filled_quantity == ctx().quantity
        ));
    }

    /// A good-till-date order cancelled at or past its expiry, with no cancel requested, expired.
    /// One cancelled before its expiry was cancelled.
    #[test]
    fn a_good_till_date_order_cancelled_at_its_expiry_expired() {
        let cancelled_at = |expiry: Timestamp| {
            let ctx = OrderContext {
                time_in_force: TimeInForce::GoodTillDate { expiry },
                ..ctx()
            };
            let raw = OrderStatus {
                order_id: 42,
                status: OrderStatusKind::Cancelled,
                filled: 7.0,
                ..OrderStatus::default()
            };
            make_order_from_status(
                &raw,
                ClientOrderId::new("cid-1"),
                &ctx,
                &PendingCancels::new(),
                Timestamp::now(),
                StatusSeen::Later,
            )
            .state
        };
        use crate::order::state::InactiveOrderState;

        // An order that expired part filled keeps what it filled.
        assert!(matches!(
            cancelled_at(Timestamp::now() - SignedDuration::from_mins(1)),
            OrderState::Inactive(InactiveOrderState::Expired(expired))
                if expired.filled_quantity == Some(Decimal::from(7))
        ));
        // IB's clock may run ahead of this host's.
        assert!(matches!(
            cancelled_at(Timestamp::now() + SignedDuration::from_secs(2)),
            OrderState::Inactive(InactiveOrderState::Expired(_))
        ));
        assert!(matches!(
            cancelled_at(Timestamp::now() + SignedDuration::from_hours(1)),
            OrderState::Inactive(InactiveOrderState::Cancelled(_))
        ));
    }

    /// A cancelled order this client asked to cancel was cancelled at its request; one it did not
    /// names no cause, as IB's status gives none.
    #[test]
    fn a_cancel_this_client_sent_is_requested_and_another_names_no_cause() {
        let reason = |pending: &PendingCancels| {
            let raw = OrderStatus {
                order_id: 42,
                status: OrderStatusKind::Cancelled,
                ..OrderStatus::default()
            };
            match make_order_from_status(
                &raw,
                ClientOrderId::new("cid-1"),
                &ctx(),
                pending,
                Timestamp::now(),
                StatusSeen::Later,
            )
            .state
            {
                OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(
                    cancelled,
                )) => cancelled.reason,
                other => panic!("expected Cancelled, got {other:?}"),
            }
        };
        let pending = PendingCancels::new();
        assert_eq!(reason(&pending), None);
        pending.insert(42);
        assert_eq!(reason(&pending), Some(EndReason::Requested));
        assert_eq!(reason(&pending), None, "the pending cancel was consumed");
    }

    /// An unmodelled status must not consume a pending cancel: the entry has to
    /// survive for the confirmed `Cancelled` that may still follow.
    #[test]
    fn unknown_status_leaves_pending_cancel_intact() {
        let pending = PendingCancels::new();
        pending.insert(42);

        let raw = OrderStatus {
            order_id: 42,
            status: OrderStatusKind::Unknown("Reclassified".into()),
            ..OrderStatus::default()
        };
        let _ = make_order_from_status(
            &raw,
            ClientOrderId::new("cid-1"),
            &ctx(),
            &pending,
            Timestamp::now(),
            StatusSeen::Later,
        );

        assert!(
            pending.remove(42),
            "the pending cancel must still be there for the confirmed Cancelled"
        );
    }

    /// A rejected leg is settled even when its rollback cancel was refused: its
    /// terminal status will not be replayed, so keeping it Open would leave a
    /// phantom order.
    #[test]
    fn rejected_leg_with_failed_cancel_is_settled() {
        let accepted: Option<Result<f64, String>> = Some(Ok(0.0));
        let rejected: Option<Result<f64, String>> = Some(Err("Cancelled".into()));

        assert_eq!(
            unresolved_legs([(1, &rejected), (2, &accepted), (3, &accepted)], &[1, 2, 3]),
            vec![2, 3]
        );
    }

    /// A leg ibapi refused before writing it is not rolled back, as it never reached TWS; a leg
    /// whose send failed any other way may have, so it is cancelled with the legs before it.
    #[test]
    fn a_leg_whose_send_may_have_reached_tws_is_rolled_back() {
        assert_eq!(
            legs_to_roll_back(&ibapi::Error::Reconnecting, &[1, 2], 3),
            vec![1, 2]
        );
        assert_eq!(
            legs_to_roll_back(&ibapi::Error::InvalidArgument("no".into()), &[], 1),
            Vec::<i32>::new()
        );
        for e in [
            ibapi::Error::ConnectionReset,
            ibapi::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe)),
            ibapi::Error::Shutdown,
        ] {
            let label = e.to_string();
            assert_eq!(legs_to_roll_back(&e, &[1, 2], 3), vec![1, 2, 3], "{label}");
            assert_eq!(legs_to_roll_back(&e, &[], 1), vec![1], "{label}");
        }
    }

    /// A parent ibapi refused unwritten leaves the bracket not placed, with nothing rolled back;
    /// a parent whose write may have reached TWS is rolled back.
    #[test]
    fn a_parent_send_failure_rolls_back_only_a_parent_that_may_have_been_written() {
        let unsent = parent_send_failure(&ibapi::Error::Reconnecting, |_, _| {
            panic!("a parent refused unwritten has nothing to roll back")
        });
        assert!(matches!(
            &unsent.error,
            OrderError::NotPlaced(NotPlacedReason::NotSent(ConnectivityError::Socket(m)))
                if m.starts_with("parent order failed: ")
        ));
        assert!(unsent.unresolved.is_empty());

        let mut rolled_back = None;
        let written = parent_send_failure(&ibapi::Error::ConnectionReset, |e, message| {
            rolled_back = Some((e.is_unsent(), message));
            BracketFailure {
                error: OrderError::Rejected(ApiError::OrderRejected("rolled back".into())),
                unresolved: vec![7],
            }
        });
        let (unsent_error, message) = rolled_back.expect("a parent maybe written is rolled back");
        assert!(!unsent_error);
        assert!(message.starts_with("parent order failed: "), "{message}");
        assert_eq!(written.unresolved, vec![7]);
        assert!(matches!(
            written.error,
            OrderError::Rejected(ApiError::OrderRejected(m)) if m == "rolled back"
        ));
    }

    /// A later leg's send failure keeps `send_error`'s classification only when
    /// every rollback cancel went out; otherwise it is a non-transient
    /// rejection naming the cancels that failed.
    #[test]
    fn leg_send_error_is_transient_only_after_a_clean_rollback() {
        let clean = leg_send_error(&ibapi::Error::ConnectionReset, "sl failed".into(), "");
        assert!(matches!(clean, OrderError::Connectivity(_)));

        let dirty = leg_send_error(
            &ibapi::Error::ConnectionReset,
            "sl failed".into(),
            "; rollback cancel failed for order ids 10 (connection reset), which may be live",
        );
        match dirty {
            OrderError::Rejected(ApiError::OrderRejected(message)) => {
                assert!(message.starts_with("sl failed; rollback cancel failed"));
            }
            other => panic!("expected a non-transient rejection, got {other:?}"),
        }
    }

    /// A leg is unresolved when it reported no status, or was accepted and its
    /// rollback cancel was refused; a leg whose cancel went out is settled.
    #[test]
    fn unresolved_legs_are_no_status_or_failed_cancel() {
        let accepted: Option<Result<f64, String>> = Some(Ok(0.0));
        let rejected: Option<Result<f64, String>> = Some(Err("201".into()));
        let no_status: Option<Result<f64, String>> = None;

        assert_eq!(
            unresolved_legs([(1, &accepted), (2, &rejected), (3, &no_status)], &[]),
            vec![3]
        );
        assert_eq!(
            unresolved_legs([(1, &accepted), (2, &rejected), (3, &accepted)], &[1]),
            vec![1]
        );
        assert_eq!(
            unresolved_legs([(1, &no_status), (2, &no_status), (3, &accepted)], &[2]),
            vec![1, 2]
        );
        assert!(unresolved_legs([(1, &accepted), (2, &rejected), (3, &accepted)], &[]).is_empty());
    }

    fn bracket_request() -> BracketOrderRequest {
        BracketOrderRequest {
            instrument: InstrumentNameExchange::new("AAPL"),
            strategy: StrategyId::new("test"),
            parent_cid: ClientOrderId::new("br"),
            side: Side::Buy,
            quantity: Decimal::from(10),
            entry_price: Decimal::from(150),
            take_profit_price: Decimal::from(160),
            stop_loss_price: Decimal::from(145),
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
        }
    }

    /// A bracket is refused an immediate time in force, whose exits would end as soon as the
    /// entry filled, and `AtClose`, before anything is sent; any other maps as a single order's.
    #[test]
    fn a_bracket_is_refused_an_immediate_or_at_close_time_in_force() {
        for tif in [
            TimeInForce::ImmediateOrCancel,
            TimeInForce::FillOrKill,
            TimeInForce::AtClose,
        ] {
            assert!(
                matches!(
                    bracket_time_in_force(&tif),
                    Err(OrderError::UnsupportedTimeInForce { time_in_force, .. })
                        if time_in_force == tif
                ),
                "{tif:?}"
            );
        }
        for tif in [
            TimeInForce::GoodUntilEndOfDay,
            TimeInForce::GoodUntilCancelled { post_only: false },
        ] {
            assert_eq!(
                bracket_time_in_force(&tif).ok(),
                time_in_force_to_ib(&tif).ok(),
                "{tif:?}"
            );
        }
    }

    /// An unresolved leg comes back Open under its IB id and keeps its mapping,
    /// so the account stream can still resolve it; a settled leg comes back
    /// Inactive with the error and its mapping is released.
    #[test]
    fn failed_bracket_keeps_unresolved_legs_open_and_tracked() {
        let request = bracket_request();
        let (tp_cid, sl_cid) = derive_child_cids(&request.parent_cid);
        let order_ids = OrderIdMap::new();
        order_ids
            .register(request.parent_cid.clone(), 10, ctx())
            .unwrap();
        order_ids.register(tp_cid, 11, ctx()).unwrap();
        order_ids.register(sl_cid, 12, ctx()).unwrap();

        let result = failed_bracket(
            &request,
            [10, 11, 12],
            BracketFailure {
                error: OrderError::Rejected(ApiError::OrderRejected("boom".into())),
                unresolved: vec![11],
            },
            &order_ids,
            Timestamp::now(),
        );

        assert!(matches!(result.parent.state, OrderState::Inactive(_)));
        assert!(matches!(result.stop_loss.state, OrderState::Inactive(_)));
        match &result.take_profit.state {
            OrderState::Active(ActiveOrderState::Open(open)) => {
                assert_eq!(open.id.assigned(), Some(&OrderId::new("11")));
                assert_eq!(open.filled_quantity, Decimal::ZERO);
            }
            other => panic!("unresolved leg must be Open, got {other:?}"),
        }

        assert!(order_ids.get_client_id(10).is_none());
        assert!(order_ids.get_client_id(11).is_some());
        assert!(order_ids.get_client_id(12).is_none());
    }

    /// With no unresolved leg the failure keeps its all-inactive shape and
    /// releases every mapping, whether IB refused it or it was never sent; either
    /// way its outcome is known.
    #[test]
    fn failed_bracket_without_unresolved_legs_is_all_inactive() {
        for error in [
            OrderError::Rejected(ApiError::OrderRejected("boom".into())),
            OrderError::NotPlaced(NotPlacedReason::NotSent(ConnectivityError::Socket(
                "reconnecting".into(),
            ))),
        ] {
            let request = bracket_request();
            let (tp_cid, sl_cid) = derive_child_cids(&request.parent_cid);
            let order_ids = OrderIdMap::new();
            order_ids
                .register(request.parent_cid.clone(), 10, ctx())
                .unwrap();
            order_ids.register(tp_cid, 11, ctx()).unwrap();
            order_ids.register(sl_cid, 12, ctx()).unwrap();

            let result = failed_bracket(
                &request,
                [10, 11, 12],
                BracketFailure {
                    error,
                    unresolved: Vec::new(),
                },
                &order_ids,
                Timestamp::now(),
            );

            for leg in [&result.parent, &result.take_profit, &result.stop_loss] {
                assert!(matches!(leg.state, OrderState::Inactive(_)));
                assert!(!leg.state.is_outcome_unknown());
            }
            for ib_id in [10, 11, 12] {
                assert!(order_ids.get_client_id(ib_id).is_none());
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
mod order_reader_tests {
    use super::*;
    use crate::client::dedup::new_dedup_cache;
    use crate::trade::TradeId;
    use ibapi::orders::{OrderStatus, OrderUpdate};
    use rustrade_instrument::zone;
    use std::cell::Cell;

    /// API client `api_client_id`'s own executions alone.
    fn scope(api_client_id: i32) -> ExecutionScope {
        ExecutionScope {
            api_client_id,
            other_clients: false,
        }
    }

    /// A reader for API client scope `scope`, over `contracts` and `order_ids`.
    fn reader(
        scope: ExecutionScope,
        contracts: &ContractRegistry,
        order_ids: &OrderIdMap,
    ) -> OrderUpdateReader {
        OrderUpdateReader {
            scope,
            contracts: contracts.clone(),
            session_zone: None,
            order_ids: order_ids.clone(),
            pending_cancels: PendingCancels::new(),
            exec_buffer: ExecutionBuffer::new(),
            clock: OrderClock::default(),
            restated: fnv::FnvHashSet::default(),
        }
    }

    /// Status updates for an order this client did not place, so none is forwarded.
    fn unforwarded(n: usize) -> Vec<Result<OrderUpdate, ibapi::Error>> {
        (0..n)
            .map(|_| {
                Ok(OrderUpdate::OrderStatus(OrderStatus {
                    order_id: 999,
                    ..OrderStatus::default()
                }))
            })
            .collect()
    }

    /// Run the reader over `updates` and return how many of them it pulled.
    fn run(sink: &recovery::EventSink, updates: Vec<Result<OrderUpdate, ibapi::Error>>) -> usize {
        let pulled = Cell::new(0);
        reader(scope(0), &ContractRegistry::new(), &OrderIdMap::new()).forward_frames(
            updates
                .into_iter()
                .inspect(|_| pulled.set(pulled.get() + 1)),
            sink,
        );
        pulled.get()
    }

    #[test]
    fn stops_on_the_first_update_after_the_stream_ends() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        sink.terminate(StreamTerminationReason::Error("recovery failed".into()));

        assert_eq!(run(&sink, unforwarded(3)), 1);
    }

    #[test]
    fn stops_on_the_first_update_after_the_consumer_goes() {
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        drop(rx);

        assert_eq!(run(&sink, unforwarded(3)), 1);
    }

    /// How each terminal status leaves an order's client id and IB-id entry: `Filled` frees the
    /// id and keeps the entry for late executions, `Cancelled`/`Inactive` remove both, and a
    /// working status keeps both.
    #[test]
    fn a_terminal_status_frees_the_orders_client_id() {
        use ibapi::orders::OrderStatusKind;

        for (kind, entry_kept, id_held) in [
            (OrderStatusKind::Filled, true, false),
            (OrderStatusKind::Cancelled, false, false),
            (OrderStatusKind::Inactive, false, false),
            (OrderStatusKind::Submitted, true, true),
        ] {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let sink = recovery::EventSink::new(
                tx,
                new_dedup_cache(),
                KnownLiveOrders::shared(ExchangeId::Ibkr),
                OrderClock::default(),
            );
            let order_ids = OrderIdMap::new();
            let cid = ClientOrderId::new("cid-7");
            order_ids
                .register(
                    cid.clone(),
                    7,
                    OrderContext {
                        instrument: InstrumentNameExchange::new("AAPL"),
                        side: Side::Buy,
                        price: Some(Decimal::from(100)),
                        quantity: Decimal::ONE,
                        kind: OrderKind::Limit,
                        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                        algo: IbAlgoFields::default(),
                    },
                )
                .unwrap();

            reader(scope(0), &ContractRegistry::new(), &order_ids).forward_frames(
                [Ok(OrderUpdate::OrderStatus(OrderStatus {
                    order_id: 7,
                    status: kind.clone(),
                    ..OrderStatus::default()
                }))],
                &sink,
            );

            assert!(rx.try_recv().is_ok(), "{kind:?}: the status is forwarded");
            assert_eq!(
                order_ids.get_client_id(7).is_some(),
                entry_kept,
                "{kind:?}: entry"
            );
            assert_eq!(order_ids.get_ib_id(&cid).is_some(), id_held, "{kind:?}: id");
        }
    }

    /// A day order IB ends as it is placed is reported `Cancelled` by the stream, as the placement
    /// answers it, whether the stream reads the status before the placement answers or after; one
    /// whose placement answered otherwise, or never ran, is read as any day order's end, `Expired`.
    /// A cancel this client sent still makes it requested, and the stream clears it; a
    /// good-till-date order past its expiry expired either way.
    #[test]
    fn the_stream_reports_an_order_ended_at_placement_as_the_placement_answers_it() {
        use crate::order::state::InactiveOrderState;
        use ibapi::orders::OrderStatusKind;

        #[derive(Debug, Clone, Copy)]
        enum Placement {
            Unanswered,
            AnsweredEnded,
            AnsweredWorking,
            None,
        }
        let day = TimeInForce::GoodUntilEndOfDay;
        let past = TimeInForce::GoodTillDate {
            expiry: Timestamp::now() - SignedDuration::from_mins(1),
        };
        for (placement, tif, requested, working_first, expected_expired) in [
            (Placement::Unanswered, day, false, false, false),
            (Placement::AnsweredEnded, day, false, false, false),
            (Placement::AnsweredWorking, day, false, false, true),
            (Placement::None, day, false, false, true),
            (Placement::Unanswered, day, true, false, false),
            (Placement::AnsweredEnded, past, false, false, true),
            // A working status the stream reads first leaves the mark.
            (Placement::Unanswered, day, false, true, false),
        ] {
            let case = format!(
                "{placement:?} {tif:?} requested {requested} working first {working_first}"
            );
            let (tx, mut rx) = mpsc::unbounded_channel();
            let sink = recovery::EventSink::new(
                tx,
                new_dedup_cache(),
                KnownLiveOrders::shared(ExchangeId::Ibkr),
                OrderClock::default(),
            );
            let order_ids = OrderIdMap::new();
            let context = OrderContext {
                instrument: InstrumentNameExchange::new("AAPL"),
                side: Side::Buy,
                price: Some(Decimal::from(100)),
                quantity: Decimal::ONE,
                kind: OrderKind::Limit,
                time_in_force: tif,
                algo: IbAlgoFields::default(),
            };
            let cid = ClientOrderId::new("cid-7");
            match placement {
                Placement::None => order_ids.register(cid, 7, context).unwrap(),
                _ => order_ids.register_placing(cid, 7, context).unwrap(),
            }
            let status = OrderStatus {
                order_id: 7,
                status: OrderStatusKind::Cancelled,
                ..OrderStatus::default()
            };
            let answered: Option<
                Result<Placed, OrderError<AssetNameExchange, InstrumentNameExchange>>,
            > = match placement {
                Placement::AnsweredEnded => Some(Ok(Placed::Ended(status.clone()))),
                Placement::AnsweredWorking => Some(Ok(Placed::Working(Decimal::ZERO))),
                Placement::Unanswered | Placement::None => None,
            };
            if let Some(answered) = &answered {
                settle_placement(&order_ids, 7, answered);
            }
            let mut stream = reader(scope(0), &ContractRegistry::new(), &order_ids);
            let pending_cancels = stream.pending_cancels.clone();
            if requested {
                pending_cancels.insert(7);
            }

            let working = OrderStatus {
                status: OrderStatusKind::PreSubmitted,
                ..status.clone()
            };
            let frames = working_first
                .then_some(working)
                .into_iter()
                .chain([status])
                .map(|status| Ok(OrderUpdate::OrderStatus(status)));
            stream.forward_frames(frames, &sink);

            if working_first {
                let Ok(event) = rx.try_recv() else {
                    panic!("{case}: no working report");
                };
                assert!(
                    matches!(event.kind, AccountEventKind::OrderSnapshot(_)),
                    "{case}: {:?}",
                    event.kind
                );
            }
            let Ok(event) = rx.try_recv() else {
                panic!("{case}: no report");
            };
            let AccountEventKind::OrderSnapshot(snapshot) = event.kind else {
                panic!("{case}: {:?}", event.kind);
            };
            match snapshot.0.order.state {
                OrderState::Inactive(InactiveOrderState::Expired(_)) => {
                    assert!(expected_expired, "{case}: Expired");
                }
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    assert!(!expected_expired, "{case}: Cancelled");
                    assert_eq!(
                        cancelled.reason,
                        requested.then_some(EndReason::Requested),
                        "{case}"
                    );
                }
                other => panic!("{case}: {other:?}"),
            }
            assert!(order_ids.get_client_id(7).is_none(), "{case}: entry kept");
            assert!(!pending_cancels.contains(7), "{case}: pending cancel kept");
        }
    }

    /// The stream drops the end of an order whose client order id a later order took after the
    /// placement answered it ended, and clears the cancel this client sent for it, which nothing
    /// else would.
    #[test]
    fn a_dropped_end_of_an_order_ended_at_placement_clears_its_pending_cancel() {
        use ibapi::orders::OrderStatusKind;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        let order_ids = OrderIdMap::new();
        let context = OrderContext {
            instrument: InstrumentNameExchange::new("AAPL"),
            side: Side::Buy,
            price: Some(Decimal::from(100)),
            quantity: Decimal::ONE,
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            algo: IbAlgoFields::default(),
        };
        let cid = ClientOrderId::new("cid-7");
        order_ids
            .register_placing(cid.clone(), 7, context.clone())
            .unwrap();
        let status = OrderStatus {
            order_id: 7,
            status: OrderStatusKind::Cancelled,
            ..OrderStatus::default()
        };
        settle_placement(&order_ids, 7, &Ok(Placed::Ended(status.clone())));
        order_ids.register(cid, 8, context).unwrap();
        let mut stream = reader(scope(0), &ContractRegistry::new(), &order_ids);
        let pending_cancels = stream.pending_cancels.clone();
        pending_cancels.insert(7);

        stream.forward_frames([Ok(OrderUpdate::OrderStatus(status))], &sink);

        while let Ok(event) = rx.try_recv() {
            assert!(
                !matches!(event.kind, AccountEventKind::OrderSnapshot(_)),
                "the end was reported: {:?}",
                event.kind
            );
        }
        assert!(!pending_cancels.contains(7));
    }

    /// Another API client's status under a tracked order's IB id is not this client's order's:
    /// IB numbers orders per client. It is dropped, and the tracked order keeps its entry.
    #[test]
    fn another_api_clients_status_does_not_reach_a_tracked_order() {
        use ibapi::orders::OrderStatusKind;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        let order_ids = OrderIdMap::new();
        let cid = ClientOrderId::new("cid-7");
        order_ids
            .register(
                cid.clone(),
                7,
                OrderContext {
                    instrument: InstrumentNameExchange::new("AAPL"),
                    side: Side::Buy,
                    price: Some(Decimal::from(100)),
                    quantity: Decimal::ONE,
                    kind: OrderKind::Limit,
                    time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                    algo: IbAlgoFields::default(),
                },
            )
            .unwrap();

        reader(scope(903), &ContractRegistry::new(), &order_ids).forward_frames(
            [Ok(OrderUpdate::OrderStatus(OrderStatus {
                order_id: 7,
                client_id: 905,
                status: OrderStatusKind::Cancelled,
                ..OrderStatus::default()
            }))],
            &sink,
        );

        assert!(
            matches!(
                rx.try_recv().map(|event| event.kind),
                Ok(AccountEventKind::StreamTerminated(_))
            ),
            "nothing forwarded before the stream ended"
        );
        assert_eq!(order_ids.get_ib_id(&cid), Some(7));
        assert!(order_ids.contains(7));
    }

    /// A status IB re-sends for a filled order, after its id names a later order, is dropped
    /// rather than read as the later order's, which it would end. The later order's own status is
    /// forwarded.
    #[test]
    fn a_resent_status_for_an_ended_order_does_not_reach_a_reused_id() {
        use ibapi::orders::OrderStatusKind;

        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        let order_ids = OrderIdMap::new();
        let cid = ClientOrderId::new("reused");
        let ctx = || OrderContext {
            instrument: InstrumentNameExchange::new("AAPL"),
            side: Side::Buy,
            price: Some(Decimal::from(100)),
            quantity: Decimal::ONE,
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            algo: IbAlgoFields::default(),
        };
        let status = |order_id, status| {
            Ok(OrderUpdate::OrderStatus(OrderStatus {
                order_id,
                status,
                ..OrderStatus::default()
            }))
        };
        order_ids.register(cid.clone(), 1, ctx()).unwrap();
        // One stream, which ends with the updates: the first order fills, its id is registered
        // again for a second order, then IB re-sends the first order's fill.
        let updates = [status(1, OrderStatusKind::Filled)]
            .into_iter()
            .chain(std::iter::once_with(|| {
                order_ids.register(cid.clone(), 2, ctx()).unwrap();
                status(1, OrderStatusKind::Filled)
            }))
            .chain([status(2, OrderStatusKind::Submitted)]);
        reader(scope(0), &ContractRegistry::new(), &order_ids).forward_frames(updates, &sink);

        let Ok(first) = rx.try_recv() else {
            panic!("the first order's fill is forwarded");
        };
        assert!(
            matches!(first.kind, AccountEventKind::OrderSnapshot(Snapshot(ref order)) if !matches!(order.order.state, OrderState::Active(_))),
            "{first:?}"
        );
        let Ok(event) = rx.try_recv() else {
            panic!("the later order's status is forwarded");
        };
        let AccountEventKind::OrderSnapshot(Snapshot(order)) = event.kind else {
            panic!("an order snapshot, got {event:?}");
        };
        assert!(
            matches!(order.order.state, OrderState::Active(_)),
            "it is the later, working order's: {order:?}"
        );
        assert!(
            matches!(
                rx.try_recv().map(|event| event.kind),
                Ok(AccountEventKind::StreamTerminated(_))
            ),
            "and the re-sent fill was dropped: nothing else before the stream ended"
        );
        assert_eq!(order_ids.get_ib_id(&cid), Some(2));
    }

    /// An execution and its correction, each completed by its commission report, reach the
    /// stream as a trade and an amendment of it, never as two trades.
    #[test]
    fn a_corrected_execution_is_reported_as_an_amendment() {
        use crate::trade::TradeAmendmentKind;
        use ibapi::{
            contracts::Contract,
            orders::{CommissionAndFeesReport, Execution, ExecutionData},
        };

        let contracts = ContractRegistry::new();
        contracts
            .register(
                InstrumentNameExchange::new("AAPL"),
                Contract {
                    contract_id: 265598,
                    ..Contract::default()
                },
            )
            .unwrap();
        let order_ids = OrderIdMap::new();
        order_ids
            .register(
                ClientOrderId::new("cid-7"),
                7,
                OrderContext {
                    instrument: InstrumentNameExchange::new("AAPL"),
                    side: Side::Buy,
                    price: Some(Decimal::from(100)),
                    quantity: Decimal::ONE,
                    kind: OrderKind::Limit,
                    time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                    algo: IbAlgoFields::default(),
                },
            )
            .unwrap();
        let execution = |exec_id: &str, price: f64| {
            Ok(OrderUpdate::ExecutionData(ExecutionData {
                // TWS tags an execution happening now with -1.
                request_id: -1,
                contract: Contract {
                    contract_id: 265598,
                    ..Contract::default()
                },
                execution: Execution {
                    order_id: 7,
                    execution_id: exec_id.to_string(),
                    time: "20261005 14:00:00 UTC".to_string(),
                    shares: 1.0,
                    price,
                    cumulative_quantity: 1.0,
                    ..Execution::default()
                },
            }))
        };
        let commission = |exec_id: &str| {
            Ok(OrderUpdate::CommissionAndFeesReport(
                CommissionAndFeesReport {
                    execution_id: exec_id.to_string(),
                    commission_and_fees: 1.0,
                    currency: "USD".to_string(),
                    ..CommissionAndFeesReport::default()
                },
            ))
        };

        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        reader(scope(0), &contracts, &order_ids).forward_frames(
            [
                execution("0000e0d5.5f8b1c2a.01.01", 100.0),
                commission("0000e0d5.5f8b1c2a.01.01"),
                execution("0000e0d5.5f8b1c2a.01.02", 100.5),
                commission("0000e0d5.5f8b1c2a.01.02"),
            ],
            &sink,
        );

        let AccountEventKind::Trade(original) = rx.try_recv().unwrap().kind else {
            panic!("expected the original as a trade");
        };
        assert_eq!(original.id, TradeId::new("0000e0d5.5f8b1c2a.01.01"));
        let AccountEventKind::TradeAmended(amendment) = rx.try_recv().unwrap().kind else {
            panic!("expected the correction as an amendment");
        };
        assert_eq!(amendment.original, Some(original.id));
        // The IB order id, which the order's `Open` state carries, not the client order id.
        assert_eq!(amendment.order_id, OrderId::new("7"));
        let TradeAmendmentKind::Corrected { replacement } = amendment.kind else {
            panic!("expected a resolved correction, got {:?}", amendment.kind);
        };
        assert_eq!(replacement.id, TradeId::new("0000e0d5.5f8b1c2a.01.02"));
        assert_eq!(replacement.price, Decimal::new(1005, 1));
        assert_eq!(replacement.fees.fees, Decimal::ONE);
        assert!(matches!(
            rx.try_recv().unwrap().kind,
            AccountEventKind::StreamTerminated(_)
        ));
    }

    #[test]
    fn a_shutdown_terminates_the_stream_as_one() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );

        let mut updates = unforwarded(1);
        updates.push(Err(ibapi::Error::Shutdown));
        updates.extend(unforwarded(1));

        assert_eq!(run(&sink, updates), 2, "nothing is read past the shutdown");
        assert!(matches!(
            rx.try_recv().unwrap().kind,
            AccountEventKind::StreamTerminated(StreamTerminationReason::Error(ref reason))
                if reason == recovery::CLIENT_SHUT_DOWN
        ));
        assert!(
            rx.try_recv().is_err(),
            "the stream ends with its termination"
        );
    }

    #[test]
    fn open_stream_reads_past_unforwarded_updates() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );

        assert_eq!(run(&sink, unforwarded(3)), 3);
        // The subscription ended, so the stream says so.
        assert!(matches!(
            rx.try_recv().unwrap().kind,
            AccountEventKind::StreamTerminated(StreamTerminationReason::Error(ref reason))
                if reason == "IBKR order-update stream ended"
        ));
    }

    /// A name repeated in a read's `instruments` is kept once, so the read covers it once; an
    /// empty slice filters nothing.
    #[test]
    fn instruments_filter_keeps_a_repeated_name_once() {
        let msft = InstrumentNameExchange::new("MSFT");
        let aapl = InstrumentNameExchange::new("AAPL");
        assert_eq!(
            instruments_filter(&[msft.clone(), aapl.clone(), msft.clone()]),
            Some(HashSet::from([msft, aapl]))
        );
        assert_eq!(instruments_filter(&[]), None);
    }

    mod listings {
        use super::*;
        use ibapi::{
            contracts::Contract,
            orders::{
                CommissionAndFeesReport, Execution, ExecutionData, Executions, OrderData,
                OrderState as IbOrderState, OrderStatusKind, Orders,
            },
            subscriptions::SubscriptionItem,
        };
        use rust_decimal_macros::dec;
        use std::time::Duration;

        const API_CLIENT: i32 = 903;
        const CON_ID: i32 = 265598;

        fn contracts() -> ContractRegistry {
            let contracts = ContractRegistry::new();
            contracts
                .register(
                    InstrumentNameExchange::new("AAPL"),
                    Contract {
                        contract_id: CON_ID,
                        ..Contract::default()
                    },
                )
                .unwrap();
            contracts
        }

        /// A `next_timeout` that hands out `items`, then answers as IB does at the end of a
        /// listing, at once; or, with `stalls`, only once the wait has run out.
        fn subscription<T>(
            items: Vec<Result<SubscriptionItem<T>, ibapi::Error>>,
            stalls: bool,
        ) -> impl FnMut(Duration) -> Option<Result<SubscriptionItem<T>, ibapi::Error>> {
            let mut items = items.into_iter();
            move |timeout| {
                items.next().or_else(|| {
                    if stalls {
                        std::thread::sleep(timeout);
                    }
                    None
                })
            }
        }

        fn read(
            items: Vec<Result<SubscriptionItem<u32>, ibapi::Error>>,
            stalls: bool,
            stop_at: Option<u32>,
        ) -> Result<Vec<u32>, UnindexedClientError> {
            read_while(items, stalls, stop_at, true)
        }

        fn read_while(
            items: Vec<Result<SubscriptionItem<u32>, ibapi::Error>>,
            stalls: bool,
            stop_at: Option<u32>,
            connected: bool,
        ) -> Result<Vec<u32>, UnindexedClientError> {
            let mut read = Vec::new();
            read_listing(
                "test",
                Duration::from_millis(40),
                || connected,
                subscription(items, stalls),
                |item| {
                    read.push(item);
                    if Some(item) == stop_at {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                },
            )?;
            Ok(read)
        }

        #[test]
        fn a_listing_read_ends_at_the_end_of_the_listing() {
            let items = || vec![Ok(SubscriptionItem::Data(1)), Ok(SubscriptionItem::Data(2))];
            assert_eq!(read(items(), false, None).unwrap(), [1, 2]);
            assert_eq!(
                read(items(), false, Some(1)).unwrap(),
                [1],
                "or where it breaks"
            );
        }

        /// What a stalled or failed read holds is not the whole listing, so it is not returned.
        /// A stall, or a transport loss `ibapi` recovers from, is worth retrying; another error
        /// is not.
        #[test]
        fn a_stalled_or_failed_listing_read_is_an_error() {
            let stalled = read(vec![Ok(SubscriptionItem::Data(1))], true, None);
            assert_eq!(
                stalled,
                Err(UnindexedClientError::Connectivity(
                    ConnectivityError::Timeout
                ))
            );

            let failed = |e| read(vec![Ok(SubscriptionItem::Data(1)), Err(e)], false, None);
            assert_eq!(
                failed(ibapi::Error::ConnectionReset),
                Err(UnindexedClientError::Connectivity(
                    ConnectivityError::Socket(format!("test: {}", ibapi::Error::ConnectionReset))
                ))
            );
            for permanent in [ibapi::Error::ConnectionFailed, ibapi::Error::Shutdown] {
                let label = permanent.to_string();
                assert_eq!(
                    failed(permanent),
                    Err(UnindexedClientError::Internal(format!("test: {label}")))
                );
            }
        }

        /// `ibapi` answers early when it drops a subscription's channel as well as at the end
        /// marker, so a listing that stops while the client is disconnected is not its end, and
        /// is worth retrying once `ibapi` has reconnected.
        #[test]
        fn a_listing_that_stops_while_disconnected_is_an_error() {
            let read = read_while(vec![Ok(SubscriptionItem::Data(1))], false, None, false);
            assert_eq!(
                read,
                Err(UnindexedClientError::Connectivity(
                    ConnectivityError::Socket(format!("test: {}", ListingError::Dropped))
                ))
            );
        }

        fn contract(contract_id: i32) -> Contract {
            Contract {
                contract_id,
                ..Contract::default()
            }
        }

        fn ib_notice(code: i32) -> ListingError {
            ListingError::Ibapi(ibapi::Error::Notice(ibapi::notices::Notice {
                request_id: Some(9),
                code,
                message: "notice".to_string(),
                error_time: None,
                advanced_order_reject_json: None,
            }))
        }

        /// A description resolves only when IB lists exactly one contract for it.
        #[test]
        fn a_contract_description_resolves_only_to_a_single_match() {
            assert_eq!(
                classify_contract_details(Ok(()), vec![contract(1)]),
                Ok(contract(1))
            );
            assert_eq!(
                classify_contract_details(Ok(()), Vec::new()),
                Err(ResolveContractError::NoMatch)
            );
            assert_eq!(
                classify_contract_details(Ok(()), vec![contract(1), contract(2)]),
                Err(ResolveContractError::Ambiguous {
                    matches: vec![contract(1), contract(2)]
                })
            );
        }

        /// IB answers a description that matches nothing with error 200, and any other error
        /// is a refusal. A failure, even after some matches arrived, fails the resolution: the
        /// matches read are not all there are.
        #[test]
        fn a_failed_contract_details_read_says_whether_a_retry_can_help() {
            let classify = |failure| classify_contract_details(Err(failure), vec![contract(1)]);

            assert_eq!(
                classify(ib_notice(NO_SECURITY_DEFINITION_CODE)),
                Err(ResolveContractError::NoMatch)
            );
            assert_eq!(
                classify(ib_notice(321)),
                Err(ResolveContractError::Refused {
                    code: 321,
                    message: "notice".to_string()
                })
            );

            let transient = [
                (
                    ListingError::Dropped,
                    ConnectivityError::Socket(ListingError::Dropped.to_string()),
                ),
                (
                    ListingError::Stalled(Duration::from_secs(10)),
                    ConnectivityError::Timeout,
                ),
                (
                    ListingError::Ibapi(ibapi::Error::ConnectionReset),
                    ConnectivityError::Socket(ibapi::Error::ConnectionReset.to_string()),
                ),
            ];
            for (failure, connectivity) in transient {
                let classified = classify(failure);
                assert_eq!(
                    classified,
                    Err(ResolveContractError::Connectivity(connectivity))
                );
                assert!(classified.unwrap_err().is_transient());
            }

            // ibapi has given up reconnecting, or the client is shut down: retrying cannot help.
            for permanent in [ibapi::Error::ConnectionFailed, ibapi::Error::Shutdown] {
                let classified = classify(ListingError::Ibapi(permanent));
                assert!(
                    matches!(&classified, Err(ResolveContractError::Failed(_))),
                    "{classified:?}"
                );
                assert!(!classified.unwrap_err().is_transient());
            }
            assert!(
                !ResolveContractError::Refused {
                    code: 321,
                    message: String::new()
                }
                .is_transient()
            );
            assert!(!ResolveContractError::NoMatch.is_transient());
        }

        /// An account read that `ibapi` fails with a transport loss it recovers from, or that IB
        /// does not answer in time, is worth retrying. A client that has given up reconnecting
        /// or shut down, or any other error, is not.
        #[test]
        fn an_account_read_error_says_whether_a_retry_can_help() {
            let transient = [
                (
                    ibapi::Error::ConnectionReset,
                    ConnectivityError::Socket(format!(
                        "reading: {}",
                        ibapi::Error::ConnectionReset
                    )),
                ),
                (
                    ibapi::Error::Io(std::io::Error::other("broken pipe")),
                    ConnectivityError::Socket("reading: broken pipe".to_string()),
                ),
                (
                    ibapi::Error::Reconnecting,
                    ConnectivityError::Socket(format!("reading: {}", ibapi::Error::Reconnecting)),
                ),
                (
                    ibapi::Error::TwsLinkLost,
                    ConnectivityError::Socket(format!("reading: {}", ibapi::Error::TwsLinkLost)),
                ),
                (ibapi::Error::Timeout, ConnectivityError::Timeout),
            ];
            for (e, connectivity) in transient {
                let classified = read_error("reading", e);
                assert_eq!(classified, UnindexedClientError::Connectivity(connectivity));
                assert!(classified.is_transient());
            }

            for e in [
                ibapi::Error::ConnectionFailed,
                ibapi::Error::Shutdown,
                ibapi::Error::InvalidArgument("no".into()),
            ] {
                let label = e.to_string();
                let classified = read_error("reading", e);
                assert_eq!(
                    classified,
                    UnindexedClientError::Internal(format!("reading: {label}"))
                );
                assert!(!classified.is_transient());
            }
        }

        fn account_row(account: &str, key: &str, currency: &str) -> AccountMultiValue {
            AccountMultiValue {
                account: account.to_string(),
                key: key.to_string(),
                value: "100".to_string(),
                currency: currency.to_string(),
                ..AccountMultiValue::default()
            }
        }

        /// An account's values stay live after their listing, so only its `End` item ends the
        /// read; one that stops, stalls, drops or fails before it is not a whole listing.
        #[test]
        fn an_account_values_read_needs_its_end_item() {
            let row = |key: &str| {
                Ok(SubscriptionItem::Data(
                    AccountUpdateMulti::AccountMultiValue(account_row("DU1", key, "USD")),
                ))
            };
            let end = || Ok(SubscriptionItem::Data(AccountUpdateMulti::End));
            let read = |items, stalls, connected: bool| {
                let mut keys = Vec::new();
                read_account_values(
                    "ledger of DU1",
                    Duration::from_millis(40),
                    || connected,
                    subscription(items, stalls),
                    |row| keys.push(row.key.clone()),
                )
                .map(|()| keys)
            };

            // Rows after the end are updates to the listing, not part of it.
            assert_eq!(
                read(vec![row("a"), row("b"), end(), row("c")], false, true),
                Ok(vec!["a".to_string(), "b".to_string()])
            );
            let cut_short = read(vec![row("a")], false, true);
            assert!(
                matches!(&cut_short, Err(UnindexedClientError::Internal(e)) if e.contains("DU1")),
                "{cut_short:?}"
            );
            assert_eq!(
                read(vec![row("a")], true, true),
                Err(ConnectivityError::Timeout.into())
            );
            let dropped = read(vec![row("a")], false, false);
            assert!(
                matches!(
                    dropped,
                    Err(UnindexedClientError::Connectivity(
                        ConnectivityError::Socket(_)
                    ))
                ),
                "{dropped:?}"
            );
            let refused = read(vec![row("a"), Err(ibapi::Error::Shutdown)], false, true);
            assert!(
                matches!(refused, Err(UnindexedClientError::Internal(_))),
                "{refused:?}"
            );
        }

        /// Each account needs a cash balance of its own: another account's does not stand in for
        /// it, nor does a row without cash.
        #[test]
        fn every_account_needs_a_cash_row() {
            let (one, two) = (AccountId("DU1".into()), AccountId("DU2".into()));
            let mut aggregator = BalanceAggregator::new();
            aggregator.process_ledger(&account_row("DU1", "TotalCashBalance", "USD"));
            aggregator.process_ledger(&account_row("DU2", "ExchangeRate", "USD"));
            aggregator.process_account(&account_row("DU2", "AvailableFunds", "USD"));

            assert_eq!(require_cash_row(&aggregator, &one), Ok(()));
            let missing = require_cash_row(&aggregator, &two);
            assert!(
                matches!(&missing, Err(UnindexedClientError::Internal(e)) if e.contains("DU2")),
                "{missing:?}"
            );

            // The ledger's total alone is a cash balance, in no currency that is held.
            aggregator.process_ledger(&account_row("DU2", "$LEDGER-TotalCashBalance", "BASE"));
            assert_eq!(require_cash_row(&aggregator, &two), Ok(()));
            assert_eq!(aggregator.to_balances(Timestamp::now()).len(), 1);
        }

        /// Each account's cash comes from its ledger-only listing and its `AvailableFunds` from the
        /// other, and every account must be read whole.
        #[test]
        fn balances_come_from_two_listings_of_every_account() {
            let row = |account: &str, key: &str, value: &str| {
                Ok(SubscriptionItem::Data(
                    AccountUpdateMulti::AccountMultiValue(AccountMultiValue {
                        value: value.to_string(),
                        ..account_row(account, key, "USD")
                    }),
                ))
            };
            let end = || Ok(SubscriptionItem::Data(AccountUpdateMulti::End));
            let accounts = [AccountId("DU1".into()), AccountId("DU2".into())];
            // `cash` is the key of the second account's cash row, and the flags say whether its
            // listings end.
            let calls = std::cell::RefCell::new(Vec::new());
            let read = |cash: &str, ledger_ends: bool, values_end: bool| {
                read_balances(
                    &accounts,
                    Duration::from_millis(40),
                    || true,
                    |_, account, ledger_only| {
                        let id = account.0.as_str();
                        let second = id == "DU2";
                        let (mut items, ends) = match ledger_only {
                            LedgerOnly::Yes => (
                                vec![
                                    row(id, if second { cash } else { "TotalCashBalance" }, "1000"),
                                    row(id, "ExchangeRate", "1"),
                                    row(id, "AccruedCash", "3"),
                                ],
                                ledger_ends,
                            ),
                            // Unprefixed, the account's own accrual reads like the ledger's.
                            LedgerOnly::No => (
                                vec![
                                    row(id, "AvailableFunds", if second { "20" } else { "500" }),
                                    row(id, "AccruedCash", "77"),
                                    row(id, "TotalCashBalance", "1000"),
                                    row(id, "ExchangeRate", "1"),
                                ],
                                values_end,
                            ),
                        };
                        if ends || !second {
                            items.push(end());
                        }
                        calls.borrow_mut().push((id.to_string(), "request"));
                        let mut next = subscription(items, false);
                        let (calls, id) = (&calls, id.to_string());
                        Ok(move |timeout| {
                            calls.borrow_mut().push((id.clone(), "read"));
                            next(timeout)
                        })
                    },
                )
            };

            let before = Timestamp::now();
            let balances = read("TotalCashBalance", true, true).unwrap();
            assert_eq!(balances.len(), 1, "{balances:?}");
            let usd = &balances[0];
            assert_eq!(
                (usd.balance.total, usd.balance.free, usd.balance.accrued),
                (dec!(2000), dec!(520), Some(dec!(6)))
            );
            assert!(before <= usd.time_exchange && usd.time_exchange <= Timestamp::now());
            // Both listings of an account are requested before either is read.
            for account in ["DU1", "DU2"] {
                let calls = calls.borrow();
                let of_account = calls.iter().filter(|(id, _)| id == account);
                let first: Vec<_> = of_account.map(|(_, call)| *call).take(3).collect();
                assert_eq!(first, ["request", "request", "read"], "{account}");
            }

            for (what, result) in [
                ("no cash row", read("NetLiquidation", true, true)),
                ("ledger cut short", read("TotalCashBalance", false, true)),
                ("values cut short", read("TotalCashBalance", true, false)),
            ] {
                assert!(
                    matches!(&result, Err(UnindexedClientError::Internal(e)) if e.contains("DU2")),
                    "{what}: {result:?}"
                );
            }
        }

        /// Only an account that lists no `AvailableFunds` is warned about, and its balances are
        /// read all the same.
        #[test]
        fn an_account_without_available_funds_is_warned_about() {
            let (log, _guard) = crate::test_log::capture_warnings();
            let accounts = [AccountId("DU1".into()), AccountId("DU2".into())];
            let balances = read_balances(
                &accounts,
                Duration::from_millis(40),
                || true,
                |_, account, ledger_only| {
                    let id = account.0.as_str();
                    let keys: &[&str] = match ledger_only {
                        LedgerOnly::Yes => &["TotalCashBalance", "ExchangeRate"],
                        LedgerOnly::No if id == "DU1" => &["AvailableFunds"],
                        LedgerOnly::No => &["NetLiquidation"],
                    };
                    let rows = keys.iter().map(|key| {
                        AccountUpdateMulti::AccountMultiValue(account_row(id, key, "USD"))
                    });
                    let items = rows
                        .chain([AccountUpdateMulti::End])
                        .map(|update| Ok(SubscriptionItem::Data(update)))
                        .collect();
                    Ok(subscription(items, false))
                },
            )
            .unwrap();

            assert_eq!(balances.len(), 1, "{balances:?}");
            let log = log.text();
            let warnings: Vec<_> = log.lines().collect();
            assert_eq!(warnings.len(), 1, "{log}");
            assert!(
                warnings[0].contains("no AvailableFunds") && warnings[0].contains("DU2"),
                "{log}"
            );
        }

        fn listed(api_client_id: i32, order_id: i32, order: ibapi::orders::Order) -> Orders {
            Orders::OpenOrder(OrderData {
                contract: Contract {
                    contract_id: CON_ID,
                    ..Contract::default()
                },
                order: ibapi::orders::Order {
                    client_id: api_client_id,
                    order_id,
                    ..order
                },
                order_state: IbOrderState {
                    status: OrderStatusKind::Submitted,
                    ..IbOrderState::default()
                },
            })
        }

        fn status(
            api_client_id: i32,
            order_id: i32,
            status: OrderStatusKind,
            filled: f64,
        ) -> Orders {
            Orders::OrderStatus(OrderStatus {
                order_id,
                client_id: api_client_id,
                status,
                filled,
                ..OrderStatus::default()
            })
        }

        fn stop_order() -> ibapi::orders::Order {
            ibapi::orders::Order {
                action: ibapi::orders::Action::Sell,
                order_type: Some(ibapi::orders::OrderType::Stop),
                total_quantity: 3.0,
                aux_price: Some(140.5),
                tif: ibapi::orders::TimeInForce::Day,
                ..ibapi::orders::Order::default()
            }
        }

        /// This client's open orders, by IB order id: a tracked one under its client order id,
        /// another under its IB order id, each with the terms IB lists and the fill its status
        /// reports.
        #[test]
        fn open_orders_are_this_api_clients_with_their_fills() {
            let order_ids = OrderIdMap::new();
            order_ids
                .register(
                    ClientOrderId::new("tracked"),
                    2,
                    OrderContext {
                        instrument: InstrumentNameExchange::new("AAPL"),
                        side: Side::Buy,
                        price: Some(dec!(150)),
                        quantity: dec!(10),
                        kind: OrderKind::Limit,
                        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                        algo: IbAlgoFields::default(),
                    },
                )
                .unwrap();

            let listed_orders = open_orders_from_listing(
                [
                    listed(API_CLIENT, 5, stop_order()),
                    status(API_CLIENT, 5, OrderStatusKind::PreSubmitted, 0.0),
                    // Modified since it was placed: a limit of 12 at 151.
                    listed(
                        API_CLIENT,
                        2,
                        ibapi::orders::Order {
                            action: ibapi::orders::Action::Buy,
                            order_type: Some(ibapi::orders::OrderType::Limit),
                            total_quantity: 12.0,
                            limit_price: Some(151.0),
                            tif: ibapi::orders::TimeInForce::GoodTillCanceled,
                            ..ibapi::orders::Order::default()
                        },
                    ),
                    status(API_CLIENT, 2, OrderStatusKind::Submitted, 4.0),
                    // Another API client's order under the tracked order's id.
                    listed(904, 2, stop_order()),
                    status(904, 2, OrderStatusKind::Submitted, 9.0),
                ],
                API_CLIENT,
                &contracts(),
                &order_ids,
                None,
                Timestamp::now(),
            );

            assert_eq!(listed_orders.len(), 2, "{listed_orders:?}");
            // Only the tracked order is named as placed: the other has no order reference.
            let exact: Vec<_> = listed_orders
                .iter()
                .map(ListedOpenOrder::is_exact)
                .collect();
            assert_eq!(exact, [true, false]);
            let orders: Vec<_> = listed_orders
                .into_iter()
                .map(|listed| listed.order.unwrap())
                .collect();
            let (tracked, untracked) = (&orders[0], &orders[1]);
            assert_eq!(tracked.key.cid, ClientOrderId::new("tracked"));
            assert_eq!(tracked.kind, OrderKind::Limit);
            assert_eq!(tracked.price, Some(dec!(151)));
            assert_eq!(tracked.quantity, dec!(12));
            assert_eq!(tracked.state.id, VenueOrderId::Assigned(OrderId::new("2")));
            assert_eq!(tracked.state.filled_quantity, dec!(4));

            assert_eq!(untracked.key.cid, ClientOrderId::new("5"));
            assert_eq!(
                untracked.key.instrument,
                InstrumentNameExchange::new("AAPL")
            );
            assert_eq!(untracked.side, Side::Sell);
            assert_eq!(untracked.quantity, dec!(3));
            assert_eq!(
                untracked.kind,
                OrderKind::Stop {
                    trigger_price: dec!(140.5)
                }
            );
            assert_eq!(untracked.time_in_force, TimeInForce::GoodUntilEndOfDay);
            assert_eq!(
                untracked.state.id,
                VenueOrderId::Assigned(OrderId::new("5"))
            );
            assert_eq!(untracked.state.filled_quantity, Decimal::ZERO);
        }

        /// A tracked order whose listed terms do not read back is reported with the terms held,
        /// and exactly: it is still named as placed.
        #[test]
        fn a_tracked_order_whose_listed_terms_do_not_read_back_keeps_those_held() {
            let order_ids = OrderIdMap::new();
            let held = OrderContext {
                instrument: InstrumentNameExchange::new("AAPL"),
                side: Side::Buy,
                price: Some(dec!(150)),
                quantity: dec!(10),
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                algo: IbAlgoFields::default(),
            };
            order_ids
                .register(ClientOrderId::new("tracked"), 2, held)
                .unwrap();

            let listed_orders = open_orders_from_listing(
                [
                    listed(API_CLIENT, 2, ibapi::orders::Order::default()),
                    status(API_CLIENT, 2, OrderStatusKind::Submitted, 4.0),
                ],
                API_CLIENT,
                &contracts(),
                &order_ids,
                None,
                Timestamp::now(),
            );

            assert_eq!(listed_orders.len(), 1, "{listed_orders:?}");
            assert!(listed_orders[0].is_exact());
            let order = listed_orders[0].order.as_ref().unwrap();
            assert_eq!(order.key.cid, ClientOrderId::new("tracked"));
            assert_eq!(order.price, Some(dec!(150)));
            assert_eq!(order.quantity, dec!(10));
            assert_eq!(order.state.filled_quantity, dec!(4));
        }

        /// An order that has just ended, and one in a contract not registered, are not listed;
        /// one whose shape this client never sends is listed without an order, and not exactly.
        #[test]
        fn open_orders_leave_out_what_cannot_be_reported_open() {
            let unregistered = Orders::OpenOrder(OrderData {
                contract: Contract {
                    contract_id: 1,
                    ..Contract::default()
                },
                order: ibapi::orders::Order {
                    client_id: API_CLIENT,
                    order_id: 3,
                    ..stop_order()
                },
                order_state: IbOrderState::default(),
            });
            let unreadable = ibapi::orders::Order {
                order_type: Some(ibapi::orders::OrderType::Relative),
                ..stop_order()
            };

            let orders = open_orders_from_listing(
                [
                    listed(API_CLIENT, 1, stop_order()),
                    status(API_CLIENT, 1, OrderStatusKind::Cancelled, 0.0),
                    unregistered,
                    listed(API_CLIENT, 4, unreadable),
                ],
                API_CLIENT,
                &contracts(),
                &OrderIdMap::new(),
                None,
                Timestamp::now(),
            );
            assert_eq!(orders.len(), 1, "{orders:?}");
            assert!(orders[0].order.is_none());
            assert!(!orders[0].is_exact());
        }

        fn referenced(order_ref: &str) -> ibapi::orders::Order {
            ibapi::orders::Order {
                order_ref: order_ref.to_owned(),
                ..stop_order()
            }
        }

        /// A tracked order IB lists with terms it has not validated yet (`PendingSubmit`,
        /// `ApiPending`) keeps the terms held, and when those differ, an amend is pending and its
        /// status is unknown. Validated terms, or unvalidated ones equal to the held, list live.
        #[test]
        fn unvalidated_listed_terms_are_not_adopted() {
            let cid = ClientOrderId::new("amended");
            // A strategy the listing does not carry: the order is reported under the asked key.
            let key = OrderKey {
                exchange: ExchangeId::Ibkr,
                instrument: InstrumentNameExchange::new("AAPL"),
                strategy: StrategyId::new("asked"),
                cid: cid.clone(),
            };
            let held = OrderContext {
                instrument: InstrumentNameExchange::new("AAPL"),
                side: Side::Sell,
                price: None,
                quantity: dec!(3),
                kind: OrderKind::Stop {
                    trigger_price: dec!(140.5),
                },
                time_in_force: TimeInForce::GoodUntilEndOfDay,
                algo: IbAlgoFields::default(),
            };
            let list = |trigger: f64, state: OrderStatusKind| {
                let order_ids = OrderIdMap::new();
                order_ids.register(cid.clone(), 7, held.clone()).unwrap();
                let order = ibapi::orders::Order {
                    aux_price: Some(trigger),
                    ..referenced("amended")
                };
                let listed = open_orders_from_listing(
                    [
                        listed(API_CLIENT, 7, order),
                        status(API_CLIENT, 7, state, 0.0),
                    ],
                    API_CLIENT,
                    &contracts(),
                    &order_ids,
                    None,
                    Timestamp::now(),
                );
                let [listed] = <[_; 1]>::try_from(listed).unwrap();
                let trigger = match listed.order.as_ref().unwrap().kind {
                    OrderKind::Stop { trigger_price } => trigger_price,
                    other => panic!("expected a stop, got {other:?}"),
                };
                // Another order of the instrument is listed first; it is not the one asked about.
                let other = ListedOpenOrder {
                    order: listed.order.clone().map(|order| Order {
                        key: OrderKey {
                            cid: ClientOrderId::new("other"),
                            ..order.key
                        },
                        ..order
                    }),
                    amend_pending: false,
                    ..listed.clone()
                };
                let venue = status_from_listing(&key, [other, listed.clone()]);
                (trigger, listed.amend_pending, venue)
            };

            for state in [OrderStatusKind::PendingSubmit, OrderStatusKind::ApiPending] {
                let (trigger, pending, venue) = list(141.0, state.clone());
                assert_eq!(trigger, dec!(140.5), "{state:?}: the held terms");
                assert!(pending, "{state:?}");
                assert_eq!(venue, VenueOrderStatus::Unknown, "{state:?}");

                let (trigger, pending, venue) = list(140.5, state.clone());
                assert_eq!(trigger, dec!(140.5), "{state:?}");
                assert!(!pending, "{state:?}: no amend pending");
                assert!(matches!(venue, VenueOrderStatus::Live(_)), "{state:?}");
            }
            let (trigger, pending, venue) = list(141.0, OrderStatusKind::Submitted);
            assert_eq!(trigger, dec!(141), "validated terms are adopted");
            assert!(!pending);
            match venue {
                VenueOrderStatus::Live(order) => assert_eq!(order.key, key),
                other => panic!("expected live, got {other:?}"),
            }
            assert_eq!(
                status_from_listing(
                    &OrderKey {
                        cid: ClientOrderId::new("other"),
                        ..key.clone()
                    },
                    []
                ),
                VenueOrderStatus::Unknown
            );
        }

        /// An order this client does not track, listed with a good-till-date that names no zone,
        /// has it read in the session's zone, as IB reads it.
        #[test]
        fn a_listed_good_till_date_without_a_zone_is_read_in_the_sessions() {
            let good_till_date = ibapi::orders::Order {
                tif: ibapi::orders::TimeInForce::GoodTillDate,
                good_till_date: "20261009 16:00:00".to_owned(),
                ..referenced("gtd")
            };

            let orders = open_orders_from_listing(
                [
                    listed(API_CLIENT, 7, good_till_date),
                    status(API_CLIENT, 7, OrderStatusKind::Submitted, 0.0),
                ],
                API_CLIENT,
                &contracts(),
                &OrderIdMap::new(),
                Some(&zone::get("Asia/Singapore").unwrap()),
                Timestamp::now(),
            );

            let [listed] = orders.as_slice() else {
                panic!("one order: {orders:?}");
            };
            assert_eq!(
                listed.order.as_ref().unwrap().time_in_force,
                crate::order::TimeInForce::GoodTillDate {
                    expiry: "2026-10-09T08:00:00Z".parse::<Timestamp>().unwrap()
                }
            );
        }

        /// An order this client does not track, such as one placed before a restart, is named by
        /// the client order id its order reference carries, and tracked from then on, with the
        /// algo IB lists for it, so an amend sends it again.
        #[test]
        fn an_untracked_order_is_named_by_its_reference_and_adopted() {
            let order_ids = OrderIdMap::new();
            let adaptive = IbAlgoFields::of(Some(&crate::order::venue_options::IbAlgo::Adaptive {
                priority: crate::order::venue_options::AdaptivePriority::Patient,
            }));
            let listed = open_orders_from_listing(
                [
                    listed(
                        API_CLIENT,
                        7,
                        ibapi::orders::Order {
                            algo_strategy: adaptive.strategy.clone(),
                            algo_params: adaptive.params.clone(),
                            ..referenced("before-restart")
                        },
                    ),
                    status(API_CLIENT, 7, OrderStatusKind::Submitted, 1.0),
                ],
                API_CLIENT,
                &contracts(),
                &order_ids,
                None,
                Timestamp::now(),
            );

            assert_eq!(listed.len(), 1, "{listed:?}");
            assert!(listed[0].is_exact());
            let order = listed[0].order.as_ref().unwrap();
            assert_eq!(order.key.cid, ClientOrderId::new("before-restart"));
            assert_eq!(order.state.filled_quantity, dec!(1));
            assert_eq!(
                order_ids.get_ib_id(&ClientOrderId::new("before-restart")),
                Some(7)
            );
            let (_, ctx) = order_ids.get_client_id_and_context(7).unwrap();
            assert_eq!(ctx.quantity, dec!(3));
            assert_eq!(ctx.algo, adaptive);
        }

        /// A tracked order under the listed order's IB order id but another client order id is an
        /// earlier order whose id IB reused: the tracked one keeps its mapping, and the listed
        /// order, which cannot be tracked under its reference, is listed under its IB order id and
        /// not exactly.
        #[test]
        fn a_reused_ib_order_id_does_not_name_the_listed_order() {
            let order_ids = OrderIdMap::new();
            order_ids
                .register(
                    ClientOrderId::new("earlier"),
                    7,
                    OrderContext {
                        instrument: InstrumentNameExchange::new("AAPL"),
                        side: Side::Buy,
                        price: Some(dec!(150)),
                        quantity: dec!(10),
                        kind: OrderKind::Limit,
                        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                        algo: IbAlgoFields::default(),
                    },
                )
                .unwrap();

            let listed = open_orders_from_listing(
                [
                    listed(API_CLIENT, 7, referenced("later")),
                    status(API_CLIENT, 7, OrderStatusKind::Submitted, 0.0),
                ],
                API_CLIENT,
                &contracts(),
                &order_ids,
                None,
                Timestamp::now(),
            );

            let order = listed[0].order.as_ref().unwrap();
            assert_eq!(order.key.cid, ClientOrderId::new("7"));
            assert!(!listed[0].is_exact());
            assert_eq!(
                order.kind,
                OrderKind::Stop {
                    trigger_price: dec!(140.5)
                }
            );
            assert_eq!(order_ids.get_ib_id(&ClientOrderId::new("earlier")), Some(7));
            assert_eq!(order_ids.get_ib_id(&ClientOrderId::new("later")), None);
        }

        /// The order check's listing names each of this client's orders by its reference, or else
        /// its tracked id, keeps one that has just ended, and adopts nothing.
        #[test]
        fn listed_cids_name_this_clients_orders_without_adopting_them() {
            let order_ids = OrderIdMap::new();
            order_ids
                .register(
                    ClientOrderId::new("tracked"),
                    2,
                    OrderContext {
                        instrument: InstrumentNameExchange::new("AAPL"),
                        side: Side::Buy,
                        price: Some(dec!(150)),
                        quantity: dec!(10),
                        kind: OrderKind::Limit,
                        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                        algo: IbAlgoFields::default(),
                    },
                )
                .unwrap();

            let cids = listed_cids(
                [
                    listed(API_CLIENT, 1, referenced("ended")),
                    status(API_CLIENT, 1, OrderStatusKind::Cancelled, 0.0),
                    listed(API_CLIENT, 2, stop_order()),
                    listed(API_CLIENT, 3, stop_order()),
                    listed(904, 4, referenced("other-client")),
                ],
                API_CLIENT,
                &order_ids,
            );

            assert_eq!(
                cids,
                fnv::FnvHashSet::from_iter([
                    ClientOrderId::new("ended"),
                    ClientOrderId::new("tracked")
                ])
            );
            assert_eq!(order_ids.get_ib_id(&ClientOrderId::new("ended")), None);
        }

        /// A snapshot's instrument has complete orders only when each was read back exactly, and
        /// an instrument without a listed order has none open only if the listing was read.
        #[test]
        fn snapshot_orders_are_complete_only_when_each_is_exact() {
            let msft = InstrumentNameExchange::new("MSFT");
            let contracts = contracts();
            contracts
                .register(
                    msft.clone(),
                    Contract {
                        contract_id: 272093,
                        ..Contract::default()
                    },
                )
                .unwrap();
            let in_msft = |order_id, order| {
                let Orders::OpenOrder(mut data) = listed(API_CLIENT, order_id, order) else {
                    unreachable!()
                };
                data.contract.contract_id = 272093;
                Orders::OpenOrder(data)
            };
            let listed_orders = open_orders_from_listing(
                [
                    listed(API_CLIENT, 1, referenced("a")),
                    status(API_CLIENT, 1, OrderStatusKind::Submitted, 0.0),
                    // Entered in TWS: no reference, so named by its IB order id.
                    in_msft(2, stop_order()),
                    status(API_CLIENT, 2, OrderStatusKind::Submitted, 0.0),
                    in_msft(3, referenced("b")),
                    status(API_CLIENT, 3, OrderStatusKind::Submitted, 0.0),
                ],
                API_CLIENT,
                &contracts,
                &OrderIdMap::new(),
                None,
                Timestamp::now(),
            );

            let mut orders = SnapshotOrders::new(Some(listed_orders));
            let (aapl_orders, aapl_complete) = orders.take(&InstrumentNameExchange::new("AAPL"));
            assert_eq!(aapl_orders.len(), 1);
            assert!(aapl_complete);
            let (msft_orders, msft_complete) = orders.take(&msft);
            assert_eq!(msft_orders.len(), 2);
            assert!(!msft_complete);
            assert_eq!(
                orders.take(&InstrumentNameExchange::new("TSLA")),
                (vec![], true)
            );

            let mut unread = SnapshotOrders::new(None);
            assert_eq!(unread.take(&msft), (vec![], false));
        }

        fn executed(api_client_id: i32, order_id: i32, exec_id: &str, time: &str) -> Executions {
            Executions::ExecutionData(ExecutionData {
                request_id: 9001,
                contract: Contract {
                    contract_id: CON_ID,
                    ..Contract::default()
                },
                execution: Execution {
                    order_id,
                    client_id: api_client_id,
                    execution_id: exec_id.to_string(),
                    time: time.to_string(),
                    shares: 1.0,
                    price: 100.0,
                    cumulative_quantity: 1.0,
                    ..Execution::default()
                },
            })
        }

        fn commission(exec_id: &str) -> Executions {
            Executions::CommissionAndFeesReport(CommissionAndFeesReport {
                execution_id: exec_id.to_string(),
                commission_and_fees: 1.25,
                currency: "USD".to_string(),
                ..CommissionAndFeesReport::default()
            })
        }

        /// The trades of a read: this API client's executions in the span, each under its IB
        /// order id, with the fee of its commission report, or an unknown fee without one.
        #[test]
        fn trades_carry_their_ib_order_id_and_commission() {
            let at = |s: &str| s.parse::<Timestamp>().unwrap();
            let trades = trades_from_executions(
                [
                    executed(API_CLIENT, 7, "paired", "20261007 10:00:02 UTC"),
                    commission("paired"),
                    // Earlier than the paired one, and returned first: in time order.
                    executed(API_CLIENT, 7, "unpaired", "20261007 10:00:01 UTC"),
                    executed(API_CLIENT, 7, "too-early", "20261007 09:59:59 UTC"),
                    commission("too-early"),
                    executed(905, 7, "other-client", "20261007 10:00:03 UTC"),
                    commission("other-client"),
                ],
                scope(API_CLIENT),
                &contracts(),
                None,
                at("2026-10-07T10:00:00Z")..=at("2026-10-07T11:00:00Z"),
                None,
            );

            let read: Vec<_> = trades
                .iter()
                .map(|trade| {
                    (
                        trade.id.0.as_str(),
                        trade.order_id.0.as_str(),
                        trade.fees.asset.as_ref(),
                        trade.fees.fees,
                    )
                })
                .collect();
            assert_eq!(
                read,
                [
                    ("unpaired", "7", execution::UNKNOWN_FEE_ASSET, Decimal::ZERO),
                    ("paired", "7", "USD", dec!(1.25)),
                ]
            );

            let filtered = trades_from_executions(
                [
                    executed(API_CLIENT, 7, "paired", "20261007 10:00:00 UTC"),
                    commission("paired"),
                ],
                scope(API_CLIENT),
                &contracts(),
                None,
                at("2026-10-07T10:00:00Z")..=at("2026-10-07T11:00:00Z"),
                Some(&HashSet::from([InstrumentNameExchange::new("MSFT")])),
            );
            assert!(filtered.is_empty(), "{filtered:?}");

            // Opted in to other clients' fills, another client's is read too, as external and
            // under a name its client's order id cannot share with this client's.
            let all_clients = trades_from_executions(
                [
                    executed(API_CLIENT, 7, "own", "20261007 10:00:00 UTC"),
                    commission("own"),
                    executed(905, 7, "other-client", "20261007 10:00:01 UTC"),
                    commission("other-client"),
                ],
                ExecutionScope {
                    api_client_id: API_CLIENT,
                    other_clients: true,
                },
                &contracts(),
                None,
                at("2026-10-07T10:00:00Z")..=at("2026-10-07T11:00:00Z"),
                None,
            );
            let read: Vec<_> = all_clients
                .iter()
                .map(|trade| (trade.order_id.0.as_str(), trade.origin))
                .collect();
            assert_eq!(
                read,
                [
                    ("7", crate::trade::TradeOrigin::Order),
                    ("client:905:7", crate::trade::TradeOrigin::External)
                ]
            );

            // A read selects by time, so an execution whose time does not read is skipped:
            // in a zone that is not a tz database name, or naming none without a session zone.
            // With the session's zone, one naming none is read in it.
            let singapore = zone::get("Asia/Singapore").unwrap();
            let untimed = |session_zone: Option<&TimeZone>| {
                trades_from_executions(
                    [
                        executed(API_CLIENT, 7, "unknown-zone", "20261007 10:00:00 Nowhere"),
                        commission("unknown-zone"),
                        executed(API_CLIENT, 7, "no-zone", "20261007 18:00:00"),
                        commission("no-zone"),
                    ],
                    scope(API_CLIENT),
                    &contracts(),
                    session_zone,
                    at("2026-10-07T10:00:00Z")..=at("2026-10-07T11:00:00Z"),
                    None,
                )
                .into_iter()
                .map(|trade| (trade.id.0.to_string(), trade.time_exchange))
                .collect::<Vec<_>>()
            };
            assert_eq!(untimed(None), []);
            assert_eq!(
                untimed(Some(&singapore)),
                [("no-zone".to_string(), at("2026-10-07T10:00:00Z"))]
            );
        }
    }

    /// Terms: an `OpenOrder` of an order this client tracks, and the status IB sends after it.
    mod terms {
        use super::*;
        use crate::{order::report::ReportedTerms, order::state::ActiveOrderState};
        use ibapi::{
            contracts::Contract,
            orders::{Order as IbOrder, OrderData, OrderStatusKind},
        };
        use rust_decimal_macros::dec;

        const CLIENT: i32 = 903;
        const CON_ID: i32 = 265598;
        const IB_ID: i32 = 7;

        fn contracts() -> ContractRegistry {
            let contracts = ContractRegistry::new();
            contracts
                .register(
                    InstrumentNameExchange::new("AAPL"),
                    Contract {
                        contract_id: CON_ID,
                        ..Contract::default()
                    },
                )
                .unwrap();
            contracts
        }

        fn placed() -> OrderContext {
            OrderContext {
                instrument: InstrumentNameExchange::new("AAPL"),
                side: Side::Buy,
                price: Some(dec!(100)),
                quantity: dec!(10),
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                algo: IbAlgoFields::default(),
            }
        }

        /// The order IB holds after a modify: a limit of `quantity` at `price`, good for the day.
        fn modified(price: f64, quantity: f64) -> IbOrder {
            IbOrder {
                client_id: CLIENT,
                order_id: IB_ID,
                action: ibapi::orders::Action::Buy,
                order_type: Some(ibapi::orders::OrderType::Limit),
                total_quantity: quantity,
                limit_price: Some(price),
                tif: ibapi::orders::TimeInForce::Day,
                order_ref: "cid-7".to_owned(),
                ..IbOrder::default()
            }
        }

        fn open_order(order: IbOrder) -> Result<OrderUpdate, ibapi::Error> {
            Ok(OrderUpdate::OpenOrder(OrderData {
                contract: Contract {
                    contract_id: CON_ID,
                    ..Contract::default()
                },
                order,
                ..OrderData::default()
            }))
        }

        fn status(filled: f64) -> Result<OrderUpdate, ibapi::Error> {
            status_of(OrderStatusKind::Submitted, filled)
        }

        fn status_of(status: OrderStatusKind, filled: f64) -> Result<OrderUpdate, ibapi::Error> {
            Ok(OrderUpdate::OrderStatus(OrderStatus {
                order_id: IB_ID,
                client_id: CLIENT,
                status,
                filled,
                ..OrderStatus::default()
            }))
        }

        /// Run a reader for API client `CLIENT`, tracking `cid-7` as placed under `IB_ID`, over
        /// `updates`, and return the order reports it forwarded, and the context it then holds.
        fn read(
            updates: Vec<Result<OrderUpdate, ibapi::Error>>,
        ) -> (
            Vec<crate::order::report::UnindexedOrderReport>,
            OrderContext,
        ) {
            let (reports, order_ids) = read_reports(updates);
            let (_, held) = order_ids.get_client_id_and_context(IB_ID).unwrap();
            (reports, held)
        }

        /// As [`read`], returning the id map, for updates that may end the order.
        fn read_reports(
            updates: Vec<Result<OrderUpdate, ibapi::Error>>,
        ) -> (Vec<crate::order::report::UnindexedOrderReport>, OrderIdMap) {
            let order_ids = OrderIdMap::new();
            order_ids
                .register(ClientOrderId::new("cid-7"), IB_ID, placed())
                .unwrap();
            let (tx, mut rx) = mpsc::unbounded_channel();
            let sink = recovery::EventSink::new(
                tx,
                new_dedup_cache(),
                KnownLiveOrders::shared(ExchangeId::Ibkr),
                OrderClock::default(),
            );
            reader(scope(CLIENT), &contracts(), &order_ids).forward_frames(updates, &sink);
            let mut reports = Vec::new();
            while let Ok(event) = rx.try_recv() {
                if let AccountEventKind::OrderSnapshot(snapshot) = event.kind {
                    reports.push(snapshot.0);
                }
            }
            (reports, order_ids)
        }

        fn filled(report: &crate::order::report::UnindexedOrderReport) -> Decimal {
            let OrderState::Active(ActiveOrderState::Open(open)) = &report.order.state else {
                panic!("expected an open order, got {:?}", report.order.state);
            };
            open.filled_quantity
        }

        /// The status after an `OpenOrder` states the terms it restated, with the status's fill;
        /// IB sends the pair twice, and each states them. A status after none states nothing.
        #[test]
        fn the_status_after_an_open_order_states_its_terms() {
            let (reports, held) = read(vec![
                status(0.0),
                open_order(modified(101.5, 12.0)),
                status(3.0),
                open_order(modified(101.5, 12.0)),
                status(3.0),
                status(4.0),
            ]);

            assert_eq!(reports.len(), 4, "{reports:?}");
            assert_eq!(reports[0].reported, ReportedTerms::NONE);
            assert_eq!(reports[0].order.price, Some(dec!(100)), "as placed");
            for report in &reports[1..3] {
                assert_eq!(report.reported, ReportedTerms::ALL);
                assert_eq!(report.order.price, Some(dec!(101.5)));
                assert_eq!(report.order.quantity, dec!(12));
                assert_eq!(report.order.time_in_force, TimeInForce::GoodUntilEndOfDay);
                assert_eq!(report.order.side, Side::Buy);
                assert_eq!(filled(report), dec!(3), "the status's fill");
            }
            assert_eq!(reports[3].reported, ReportedTerms::NONE);
            assert_eq!(
                reports[3].order.price,
                Some(dec!(101.5)),
                "the restated terms are held"
            );
            assert_eq!(held.quantity, dec!(12));
            assert!(reports.windows(2).all(|pair| {
                pair[0].order.state.time_exchange() <= pair[1].order.state.time_exchange()
            }));
        }

        /// An `OpenOrder` restates nothing, and the status after it states nothing, when its
        /// terms are not yet validated by IB (`PendingSubmit`, `ApiPending`), it is another API
        /// client's, names another order by its reference, is in another contract, is of an order
        /// this client does not track, or does not read back.
        #[test]
        fn an_open_order_that_is_not_the_tracked_orders_restates_nothing() {
            let other_client = IbOrder {
                client_id: 904,
                ..modified(101.5, 12.0)
            };
            let other_ref = IbOrder {
                order_ref: "cid-8".to_owned(),
                ..modified(101.5, 12.0)
            };
            let other_contract = Ok(OrderUpdate::OpenOrder(OrderData {
                contract: Contract {
                    contract_id: 1,
                    ..Contract::default()
                },
                order: modified(101.5, 12.0),
                ..OrderData::default()
            }));
            let untracked = IbOrder {
                order_id: 8,
                ..modified(101.5, 12.0)
            };
            let unreadable = IbOrder {
                order_type: Some(ibapi::orders::OrderType::Relative),
                ..modified(101.5, 12.0)
            };
            let no_quantity = modified(101.5, 0.0);
            let unvalidated = |status: OrderStatusKind| {
                Ok(OrderUpdate::OpenOrder(OrderData {
                    contract: Contract {
                        contract_id: CON_ID,
                        ..Contract::default()
                    },
                    order: modified(101.5, 12.0),
                    order_state: ibapi::orders::OrderState {
                        status,
                        ..ibapi::orders::OrderState::default()
                    },
                }))
            };

            for (case, open) in [
                (
                    "pending submit",
                    unvalidated(OrderStatusKind::PendingSubmit),
                ),
                ("API pending", unvalidated(OrderStatusKind::ApiPending)),
                ("another client's", open_order(other_client)),
                ("another reference", open_order(other_ref)),
                ("another contract", other_contract),
                ("untracked", open_order(untracked)),
                ("unreadable", open_order(unreadable)),
                ("zero quantity", open_order(no_quantity)),
            ] {
                let (reports, held) = read(vec![open, status(0.0)]);
                assert_eq!(reports.len(), 1, "{case}: {reports:?}");
                assert_eq!(reports[0].reported, ReportedTerms::NONE, "{case}");
                assert_eq!(reports[0].order.price, Some(dec!(100)), "{case}");
                assert_eq!(held.price, Some(dec!(100)), "{case}");
            }
        }

        /// A restatement is logged when IB states other terms or another algo than the ones held,
        /// and not when it states the ones held.
        #[test]
        fn a_restatement_is_logged_when_the_terms_or_the_algo_change() {
            use crate::test_log::capture_logs;

            let as_placed = IbOrder {
                tif: ibapi::orders::TimeInForce::GoodTillCanceled,
                ..modified(100.0, 10.0)
            };
            let other_algo = IbOrder {
                algo_strategy: "Adaptive".to_owned(),
                algo_params: vec![ibapi::contracts::TagValue {
                    tag: "adaptivePriority".to_owned(),
                    value: "Normal".to_owned(),
                }],
                ..as_placed.clone()
            };
            let other_price = IbOrder {
                limit_price: Some(101.5),
                ..as_placed.clone()
            };

            for (case, order, logged) in [
                ("the terms held", as_placed, false),
                ("another algo", other_algo, true),
                ("another price", other_price, true),
            ] {
                let (log, guard) = capture_logs(tracing::Level::DEBUG);
                let (_, held) = read(vec![open_order(order)]);
                drop(guard);
                assert_eq!(
                    log.text().contains("IBKR restated an order's terms"),
                    logged,
                    "{case}: {}",
                    log.text()
                );
                assert_eq!(held.quantity, dec!(10), "{case}");
            }
        }

        /// An `OpenOrder` that does not read back clears the mark an earlier one left, so the
        /// status after it states nothing.
        #[test]
        fn an_unreadable_open_order_withdraws_an_earlier_restatement() {
            let unreadable = IbOrder {
                order_type: Some(ibapi::orders::OrderType::Relative),
                ..modified(103.0, 12.0)
            };
            let (reports, held) = read(vec![
                open_order(modified(101.5, 12.0)),
                open_order(unreadable),
                status(0.0),
            ]);
            assert_eq!(reports.len(), 1, "{reports:?}");
            assert_eq!(reports[0].reported, ReportedTerms::NONE);
            assert_eq!(held.price, Some(dec!(101.5)), "the first was restated");
        }

        /// The mark is the status's alone: a status of another order does not take it.
        #[test]
        fn a_restatement_is_reported_by_its_own_orders_status() {
            let other = Ok(OrderUpdate::OrderStatus(OrderStatus {
                order_id: 8,
                client_id: CLIENT,
                status: OrderStatusKind::Submitted,
                ..OrderStatus::default()
            }));
            let (reports, _) = read(vec![open_order(modified(101.5, 12.0)), other, status(0.0)]);
            assert_eq!(
                reports.len(),
                1,
                "the other order is untracked: {reports:?}"
            );
            assert_eq!(reports[0].reported, ReportedTerms::ALL);
        }

        /// Another API client's status of the same IB order id, between an `OpenOrder` and its
        /// status, leaves the mark for the status of this client's order.
        #[test]
        fn another_clients_status_of_the_id_does_not_take_a_restatement() {
            let other_client = Ok(OrderUpdate::OrderStatus(OrderStatus {
                order_id: IB_ID,
                client_id: 904,
                status: OrderStatusKind::Submitted,
                ..OrderStatus::default()
            }));
            let (reports, _) = read(vec![
                open_order(modified(101.5, 12.0)),
                other_client,
                status(0.0),
            ]);
            assert_eq!(reports.len(), 1, "{reports:?}");
            assert_eq!(reports[0].reported, ReportedTerms::ALL);
            assert_eq!(reports[0].order.price, Some(dec!(101.5)));
        }

        /// A status that ends the order states the terms the `OpenOrder` before it restated.
        #[test]
        fn a_status_ending_the_order_states_its_restated_terms() {
            for (kind, filled) in [
                (OrderStatusKind::Filled, 12.0),
                (OrderStatusKind::Cancelled, 3.0),
                (OrderStatusKind::Inactive, 0.0),
            ] {
                let (reports, _) = read_reports(vec![
                    open_order(modified(101.5, 12.0)),
                    status_of(kind.clone(), filled),
                ]);
                assert_eq!(reports.len(), 1, "{kind:?}: {reports:?}");
                assert_eq!(reports[0].reported, ReportedTerms::ALL, "{kind:?}");
                assert_eq!(reports[0].order.price, Some(dec!(101.5)), "{kind:?}");
                assert_eq!(reports[0].order.quantity, dec!(12), "{kind:?}");
            }
        }
    }
}

/// The reason IB gives in the error 202 after a `Cancelled`, carried into the order's report.
#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
mod end_reason_tests {
    use super::*;
    use crate::client::dedup::new_dedup_cache;
    use ibapi::{
        notices::Notice,
        orders::{OrderStatus, OrderStatusKind, OrderUpdate},
        subscriptions::SubscriptionItem,
    };
    use order_reads::{END_REASON_WAIT, OrderUpdates, Read};
    use std::time::Duration;

    const PRICE_CHECK: &str = "Order Canceled - reason:We cannot accept an order at a limit \
        price at or more aggressive than 360.25. <br>Use a limit price closer to 340.24.";
    const PRICE_CHECK_PLAIN: &str = "We cannot accept an order at a limit price at or more \
        aggressive than 360.25. Use a limit price closer to 340.24.";

    /// A scripted subscription that records the wait of each read, and with `closing`, ends the
    /// account stream as it makes the read of that number (from 1).
    struct Recorded {
        reads: std::vec::IntoIter<Read>,
        waits: Vec<Option<Duration>>,
        closing: Option<(usize, recovery::EventSink)>,
    }

    impl OrderUpdates for &mut Recorded {
        fn read(&mut self, wait: Option<Duration>) -> Read {
            self.waits.push(wait);
            if let Some((at, sink)) = &self.closing
                && *at == self.waits.len()
            {
                sink.terminate(StreamTerminationReason::Error("closed".into()));
            }
            self.reads.next().unwrap_or(Read::Ended)
        }
    }

    fn status(order_id: i32, status: OrderStatusKind) -> Read {
        Read::Item(Ok(SubscriptionItem::Data(OrderUpdate::OrderStatus(
            OrderStatus {
                order_id,
                status,
                ..OrderStatus::default()
            },
        ))))
    }

    fn cancelled(order_id: i32) -> Read {
        status(order_id, OrderStatusKind::Cancelled)
    }

    fn notice(code: i32, order_id: i32, message: &str) -> Read {
        Read::Item(Ok(SubscriptionItem::Notice(Notice {
            request_id: Some(order_id),
            code,
            message: message.to_string(),
            error_time: None,
            advanced_order_reject_json: None,
        })))
    }

    fn ib_202(order_id: i32, message: &str) -> Read {
        notice(202, order_id, message)
    }

    /// What a run over `reads` gave: the reports in the order sent, whether the stream was
    /// terminated after them, and the wait of each read.
    struct Run {
        reports: Vec<UnindexedOrderReport>,
        terminated: bool,
        waits: Vec<Option<Duration>>,
    }

    /// Run a reader tracking orders 7 and 8 (8 under `tif_8`) over `reads`; `requested` names the
    /// IB ids this client asked to cancel.
    fn run_with(
        reads: Vec<Read>,
        requested: &[i32],
        tif_8: TimeInForce,
        closing_at: Option<usize>,
    ) -> Run {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = recovery::EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        let order_ids = OrderIdMap::new();
        for (ib_id, time_in_force) in [
            (7, TimeInForce::GoodUntilCancelled { post_only: false }),
            (8, tif_8),
        ] {
            order_ids
                .register(
                    ClientOrderId::new(format!("cid-{ib_id}")),
                    ib_id,
                    OrderContext {
                        instrument: InstrumentNameExchange::new("AAPL"),
                        side: Side::Buy,
                        price: Some(Decimal::from(100)),
                        quantity: Decimal::ONE,
                        kind: OrderKind::Limit,
                        time_in_force,
                        algo: IbAlgoFields::default(),
                    },
                )
                .unwrap();
        }
        let pending_cancels = PendingCancels::new();
        for ib_id in requested {
            pending_cancels.insert(*ib_id);
        }
        let mut reader = OrderUpdateReader {
            scope: ExecutionScope {
                api_client_id: 0,
                other_clients: false,
            },
            contracts: ContractRegistry::new(),
            session_zone: None,
            order_ids,
            pending_cancels,
            exec_buffer: ExecutionBuffer::new(),
            clock: OrderClock::default(),
            restated: fnv::FnvHashSet::default(),
        };
        let mut recorded = Recorded {
            reads: reads.into_iter(),
            waits: Vec::new(),
            closing: closing_at.map(|at| (at, sink.clone())),
        };
        reader.forward(&mut recorded, &sink);

        let mut reports = Vec::new();
        let mut terminated = false;
        while let Ok(event) = rx.try_recv() {
            match event.kind {
                AccountEventKind::OrderSnapshot(snapshot) => {
                    assert!(!terminated, "a report after the stream's end");
                    reports.push(snapshot.0);
                }
                AccountEventKind::StreamTerminated(_) => terminated = true,
                other => panic!("unexpected event {other:?}"),
            }
        }
        Run {
            reports,
            terminated,
            waits: recorded.waits,
        }
    }

    fn run(reads: Vec<Read>, requested: &[i32]) -> Run {
        run_with(
            reads,
            requested,
            TimeInForce::GoodUntilCancelled { post_only: false },
            None,
        )
    }

    fn reason(report: &UnindexedOrderReport) -> Option<EndReason> {
        match &report.order.state {
            OrderState::Inactive(state) => state.end_reason().cloned(),
            OrderState::Active(_) => None,
        }
    }

    fn other(text: &str) -> Option<EndReason> {
        Some(EndReason::Other(text.to_string()))
    }

    #[test]
    fn ibs_reason_in_the_202_after_a_cancel_becomes_the_orders() {
        let run = run(vec![cancelled(7), ib_202(7, PRICE_CHECK)], &[]);

        assert_eq!(run.reports.len(), 1);
        assert_eq!(reason(&run.reports[0]), other(PRICE_CHECK_PLAIN));
        assert!(run.terminated);
    }

    #[test]
    fn ibs_reason_wins_over_a_cancel_this_client_asked_for() {
        let run = run(vec![cancelled(7), ib_202(7, PRICE_CHECK)], &[7]);

        assert_eq!(reason(&run.reports[0]), other(PRICE_CHECK_PLAIN));
    }

    #[test]
    fn a_202_with_no_reason_leaves_the_cancel_as_it_was() {
        let asked = run(
            vec![cancelled(7), ib_202(7, "Order Canceled - reason:")],
            &[7],
        );
        assert_eq!(asked.reports.len(), 1);
        assert_eq!(reason(&asked.reports[0]), Some(EndReason::Requested));

        let not_asked = run(
            vec![cancelled(7), ib_202(7, "Order Canceled - reason:")],
            &[],
        );
        assert_eq!(not_asked.reports.len(), 1);
        assert_eq!(reason(&not_asked.reports[0]), None);
    }

    #[test]
    fn an_expiry_read_from_a_cancel_takes_ibs_reason_and_stays_an_expiry() {
        let run = run_with(
            vec![cancelled(8), ib_202(8, PRICE_CHECK)],
            &[],
            TimeInForce::GoodUntilEndOfDay,
            None,
        );

        let OrderState::Inactive(InactiveOrderState::Expired(expired)) =
            &run.reports[0].order.state
        else {
            panic!("an expiry: {:?}", run.reports[0].order.state);
        };
        assert_eq!(expired.reason, other(PRICE_CHECK_PLAIN));
    }

    #[test]
    fn another_frame_first_releases_the_cancel_without_a_reason_and_keeps_the_order() {
        let run = run(
            vec![
                cancelled(7),
                status(8, OrderStatusKind::Submitted),
                ib_202(7, PRICE_CHECK),
            ],
            &[],
        );

        assert_eq!(run.reports.len(), 2);
        assert_eq!(run.reports[0].order.key.cid, ClientOrderId::new("cid-7"));
        assert_eq!(reason(&run.reports[0]), None);
        assert_eq!(run.reports[1].order.key.cid, ClientOrderId::new("cid-8"));
    }

    #[test]
    fn another_orders_202_or_another_notice_releases_the_cancel_without_a_reason() {
        for next in [ib_202(8, PRICE_CHECK), notice(399, 7, PRICE_CHECK)] {
            let run = run(vec![cancelled(7), next], &[]);

            assert_eq!(run.reports.len(), 1);
            assert_eq!(reason(&run.reports[0]), None);
        }
    }

    #[test]
    fn a_cancel_with_nothing_after_it_is_released_when_the_wait_passes_or_the_stream_ends() {
        let timed_out = run(vec![cancelled(7), Read::TimedOut], &[]);
        assert_eq!(timed_out.reports.len(), 1);
        assert_eq!(reason(&timed_out.reports[0]), None);
        assert!(timed_out.terminated);

        let ended = run(vec![cancelled(7)], &[]);
        assert_eq!(ended.reports.len(), 1);
        assert!(ended.terminated);

        let failed = run(
            vec![cancelled(7), Read::Item(Err(ibapi::Error::Shutdown))],
            &[],
        );
        assert_eq!(failed.reports.len(), 1);
        assert!(failed.terminated);
    }

    #[test]
    fn only_the_read_after_a_cancel_waits() {
        let run = run(
            vec![
                status(8, OrderStatusKind::Submitted),
                cancelled(7),
                ib_202(7, ""),
                Read::TimedOut,
            ],
            &[],
        );

        assert_eq!(
            run.waits,
            vec![None, None, Some(END_REASON_WAIT), None, None]
        );
    }

    #[test]
    fn a_notice_the_reader_does_not_use_is_logged_by_what_it_says() {
        let of = |read: Read| {
            let Read::Item(Ok(SubscriptionItem::Notice(notice))) = read else {
                unreachable!()
            };
            NoticeLog::of(&notice)
        };
        assert_eq!(
            of(ib_202(7, PRICE_CHECK)),
            NoticeLog::LateReason(EndReason::Other(PRICE_CHECK_PLAIN.to_string()))
        );
        assert_eq!(
            of(ib_202(7, "Order Canceled - reason:")),
            NoticeLog::CancelConfirmed
        );
        assert_eq!(of(notice(399, 7, PRICE_CHECK)), NoticeLog::Other);
        // A 202 that names no order cannot be matched to one, so it is logged as any notice.
        let unnamed = Notice {
            request_id: None,
            code: 202,
            message: "Order Canceled - reason:".to_string(),
            error_time: None,
            advanced_order_reject_json: None,
        };
        assert_eq!(NoticeLog::of(&unnamed), NoticeLog::Other);
    }

    #[test]
    fn a_cancel_after_a_held_cancel_releases_it_and_is_held_in_turn() {
        let run = run(
            vec![cancelled(7), cancelled(8), ib_202(8, PRICE_CHECK)],
            &[],
        );

        assert_eq!(run.reports.len(), 2);
        assert_eq!(run.reports[0].order.key.cid, ClientOrderId::new("cid-7"));
        assert_eq!(reason(&run.reports[0]), None);
        assert_eq!(run.reports[1].order.key.cid, ClientOrderId::new("cid-8"));
        assert_eq!(reason(&run.reports[1]), other(PRICE_CHECK_PLAIN));
        assert_eq!(
            run.waits,
            vec![None, Some(END_REASON_WAIT), Some(END_REASON_WAIT), None]
        );
    }

    #[test]
    fn a_cancel_of_an_order_this_client_does_not_track_is_not_held() {
        let run = run(vec![cancelled(99), Read::TimedOut], &[]);

        assert!(run.reports.is_empty());
        assert_eq!(run.waits, vec![None, None, None]);
    }

    #[test]
    fn a_held_cancel_is_not_sent_once_the_stream_closed() {
        let run = run_with(
            vec![cancelled(7), ib_202(7, PRICE_CHECK)],
            &[],
            TimeInForce::GoodUntilCancelled { post_only: false },
            Some(2),
        );

        assert!(run.reports.is_empty(), "{:?}", run.reports);
        assert!(run.terminated);
        assert_eq!(run.waits.len(), 2, "no read after the stream closed");
    }

    #[test]
    fn a_status_that_is_not_a_cancel_is_sent_at_once() {
        for kind in [
            OrderStatusKind::Filled,
            OrderStatusKind::Inactive,
            OrderStatusKind::Submitted,
        ] {
            let run = run(vec![status(7, kind.clone()), ib_202(7, PRICE_CHECK)], &[]);

            assert_eq!(run.reports.len(), 1, "{kind:?}");
            assert_eq!(run.waits, vec![None, None, None], "{kind:?}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod made_amend_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// A made amend updates the quantity the known-live set measures fills against, and the terms
    /// the order id map holds; an amend down to the filled quantity ends the order.
    #[test]
    fn a_made_amend_is_recorded_in_both_sets() {
        let cid = ClientOrderId::new("amended");
        let key = OrderKey {
            exchange: ExchangeId::Ibkr,
            instrument: InstrumentNameExchange::new("AAPL"),
            strategy: StrategyId::new("strategy"),
            cid: cid.clone(),
        };
        let held = OrderContext {
            instrument: InstrumentNameExchange::new("AAPL"),
            side: Side::Buy,
            price: Some(dec!(100)),
            quantity: dec!(10),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            algo: IbAlgoFields::default(),
        };
        let open = || {
            Open::new(
                VenueOrderId::Assigned(OrderId::new("7")),
                OrderClock::default().now(),
                dec!(4),
            )
        };
        let record = |quantity| {
            let order_ids = OrderIdMap::new();
            order_ids.register(cid.clone(), 7, held.clone()).unwrap();
            let known_live = KnownLiveOrders::shared(ExchangeId::Ibkr);
            known_live
                .lock()
                .live(&key, held.quantity, held.kind, &open());
            let stated = OrderContext {
                price: Some(dec!(101)),
                quantity,
                ..held.clone()
            };
            let made = record_made_amend(&known_live, &order_ids, &key, 7, stated.clone(), open());
            assert_eq!(made.price, Some(dec!(101)));
            assert_eq!(made.quantity, quantity);
            assert_eq!(made.open.id, VenueOrderId::Assigned(OrderId::new("7")));
            assert_eq!(made.previous_id, None);
            let (_, restated) = order_ids.get_client_id_and_context(7).unwrap();
            assert_eq!(
                (restated.price, restated.quantity, restated.kind),
                (stated.price, stated.quantity, stated.kind)
            );
            known_live.lock().contains(&cid)
        };

        assert!(record(dec!(12)), "an order with quantity left stays live");
        assert!(
            !record(dec!(4)),
            "an order amended down to its fill has ended"
        );
    }
}
