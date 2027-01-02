#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
#![warn(
    unused,
    clippy::cognitive_complexity,
    unused_crate_dependencies,
    unused_extern_crates,
    clippy::unused_self,
    clippy::useless_let_if_seq,
    missing_debug_implementations,
    rust_2018_idioms
)]
// Inherited from the barter-rs upstream: the generic, trait-heavy public API legitimately produces
// complex nested types and many-argument constructors, and `type_alias_bounds` fires on
// documentation-bearing alias bounds kept intentionally. Denying these adds churn without improving
// the API.
#![allow(clippy::type_complexity, clippy::too_many_arguments, type_alias_bounds)]

//! # rustrade-execution
//! Stream private account data from trading venues and execute orders, live or simulated.
//!
//! * **One interface**: the [`ExecutionClient`](client::ExecutionClient) trait covers orders,
//!   balances, positions and the account stream on every venue, so a strategy talks to a live
//!   venue and to the simulated one in the same way.
//! * **Simulated venue**: [`MockExchange`](exchange::mock::MockExchange) and
//!   [`MockExecution`](client::mock::MockExecution) stand in for a live venue in backtests and
//!   paper trading.
//! * **Extensible**: a new venue implements [`ExecutionClient`](client::ExecutionClient).
//!
//! ## Venues
//! Each live venue client is behind its own Cargo feature, none enabled by default: `alpaca`,
//! `binance`, `hyperliquid` and `ibkr`.
//!
//! See the [README](https://github.com/Niqnil/rustrade/blob/main/rustrade-execution/README.md)
//! for each venue's coverage.

// Silence unused_crate_dependencies for dev-dependencies used only in tests
#[cfg(test)]
use serial_test as _;
#[cfg(test)]
use temp_env as _;
#[cfg(test)]
use tokio_tungstenite as _;
#[cfg(test)]
use wiremock as _;

use crate::{
    balance::{AssetBalance, AssetBalanceUpdate},
    error::StreamTerminationReason,
    order::{
        report::OrderReport,
        request::{OrderResponseAmend, OrderResponseCancel},
    },
    position::PositionReport,
    trade::Trade,
};
use derive_more::{Constructor, From};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use rustrade_integration::collection::snapshot::Snapshot;
use serde::{Deserialize, Serialize};
// Only `emit_stream_terminated` (and its tests) name `mpsc`, both gated to the venue features —
// gate the import the same way so the default-empty feature set does not warn it as unused.
#[cfg(any(
    feature = "alpaca",
    feature = "binance",
    feature = "ibkr",
    feature = "hyperliquid"
))]
use tokio::sync::mpsc;

/// This crate's version, as set in its `Cargo.toml`.
///
/// Record it beside anything you store that this crate computed, so you can tell when the library
/// that produced it has changed and rebuild or refuse what it stored. Your own code cannot read a
/// dependency's version: `env!("CARGO_PKG_VERSION")` there gives your crate's version, not this
/// one's.
///
/// It changes on every release, including releases that leave this crate's behaviour as it was.
/// A build from a git checkout between releases reports the last release's version, even where
/// behaviour has changed since.
///
/// ```
/// // A doctest builds with this crate's own Cargo.toml values, so both name the same version.
/// assert_eq!(rustrade_execution::VERSION, env!("CARGO_PKG_VERSION"));
/// ```
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod balance;
pub mod borrow_capacity;
pub use borrow_capacity::BorrowCapacity;
pub mod cash_flow;
pub use cash_flow::{
    CashFlow, CashFlowId, CashFlowKind, CashFlowPeriod, CashFlowsRead, InterestTiming,
};
pub mod client;
/// A corporate action a venue reports on the account stream.
pub mod corporate_action;
pub mod error;
pub mod exchange;
pub mod exercise;
pub use exercise::{ExerciseAck, ExerciseInstruction, ExerciseQuantity};
pub mod expiry;
pub use expiry::{
    ExpiryAnchor, ExpiryDayCutoff, ExpirySellOut, ExpirySellOutError, LapseDeadline,
    LongOptionExpiry, SellOutAffordability,
};
pub mod fee;
pub use fee::{
    CompositeFeeModel, DatedFeeModel, FeeAssetConfig, FeeAssetConfigError, FeeBasis, FeeChange,
    FeeComponent, FeeInput, FeeModel, FeeModelConfig, FeeModelError, FeeModelOverrides,
    FeeModelOverridesError, Liquidity, PerContractFeeModel, PercentageFeeModel, PriceBand,
    PriceBands, PriceBandsError, SpotFeeAsset, ZeroFeeModel,
};
pub mod fill;
pub use fill::{
    BidAskFillModel, FillContext, FillModel, LastPriceFillModel, MarketOrderTiming,
    MidpointFillModel, NextBarPrice, SimFillConfig,
};
pub mod fill_recovery;
pub use fill_recovery::{FillRecoveryFailure, FillRecoveryGap, FillRecoveryScope};
pub mod holding_cost;
pub use holding_cost::{
    AccrualDays, BorrowFeeModel, DailyAccrual, DayCount, FinancingModel, FinancingRates,
    FundingModel, HeldPosition, HoldingCharge, HoldingCostModel, HolidayCalendar, RateSeries,
    RateSeriesUnsorted, SettlementCalendar, WeekendsOnly,
};
pub mod impact;
pub use impact::{MarketImpactConfig, MarketImpactConfigError};
pub mod indexer;
pub mod map;
pub mod margin;
pub use margin::{
    DailyMarginInterest, InterestCharge, InterestDue, InterestSchedule, MarginEffect,
    MarginInterestModel, PeriodicMarginInterest, SpotMarginConfig, SpotMarginConfigError,
    SpotMarginKind, SpotMarginLiquidation, SpotMarginRegime,
};
pub mod margin_debt;
pub use margin_debt::{MarginDebtKind, MarginDebtUpdate};
pub mod market;
pub use market::{MarketBar, MarketDepth, MarketObservation, MarketSnapshot, MarketTrade};
pub mod notice;
pub use notice::{AccountNotice, NoticeKind};
pub mod order;
pub mod position;
pub mod reduce_only;
pub mod rules;
pub use rules::{
    AmendRule, InstrumentSpecError, MinNotionalScope, OrderRules, OrderRulesField, PreSendRules,
    ValueRule,
};
pub mod short_option;
pub use short_option::{Collateral, ShortPutCollateral};
pub mod shortability;
pub mod slippage;
pub use shortability::{Shortability, ShortabilityProvider, ShortabilityTable};
pub use slippage::{SlippageConfig, SlippageConfigError};
pub mod stock_borrow;
pub use stock_borrow::{
    CloseSeries, CloseSeriesError, HeldShort, Locate, LocateCharge, StockBorrowCharge,
    StockBorrowError, StockBorrowFee, StockBorrowModel, StockBorrowTerms, StockBorrowTermsError,
};
pub mod stock_margin;
pub use stock_margin::{
    MarginBand, MarginEnforcement, MarginSchedule, MarginScheduleError, StockMarginRequirement,
    UsEquityMarginConfig, UsEquityMarginConfigError,
};
pub mod stored;
// Only the venue clients' tests assert on logged lines.
#[cfg(all(
    test,
    any(feature = "alpaca", feature = "hyperliquid", feature = "ibkr")
))]
mod test_log;
pub mod trade;

/// Convenient type alias for an [`AccountEvent`] keyed with [`ExchangeId`],
/// [`AssetNameExchange`], and [`InstrumentNameExchange`].
pub type UnindexedAccountEvent =
    AccountEvent<ExchangeId, AssetNameExchange, InstrumentNameExchange>;

/// Convenient type alias for an [`AccountSnapshot`] keyed with [`ExchangeId`],
/// [`AssetNameExchange`], and [`InstrumentNameExchange`].
pub type UnindexedAccountSnapshot =
    AccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange>;

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct AccountEvent<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> {
    pub exchange: ExchangeKey,
    pub kind: AccountEventKind<ExchangeKey, AssetKey, InstrumentKey>,
}

impl<ExchangeKey, AssetKey, InstrumentKey> AccountEvent<ExchangeKey, AssetKey, InstrumentKey> {
    pub fn new<K>(exchange: ExchangeKey, kind: K) -> Self
    where
        K: Into<AccountEventKind<ExchangeKey, AssetKey, InstrumentKey>>,
    {
        Self {
            exchange,
            kind: kind.into(),
        }
    }

    /// Named constructor for the terminal [`StreamTerminated`](AccountEventKind::StreamTerminated)
    /// event carrying the given [`StreamTerminationReason`].
    pub(crate) fn stream_terminated(
        exchange: ExchangeKey,
        reason: StreamTerminationReason,
    ) -> Self {
        Self {
            exchange,
            kind: AccountEventKind::StreamTerminated(reason),
        }
    }
}

/// Best-effort in-band emit of a terminal
/// [`StreamTerminated`](AccountEventKind::StreamTerminated) on the account-event channel, sent just
/// before a venue's stream task exits so stream death is delivered in-band rather than inferred from
/// channel EOF.
///
/// Shared by the channel-based venue connectors (Binance spot/margin, Alpaca, IBKR, Hyperliquid)
/// so the single send of the terminal event lives in one place, at the abstraction level where
/// [`AccountEvent`] is defined rather than inside any one vendor module. (The Mock client yields
/// into a `Stream` rather than an mpsc channel, so it builds the terminal event via
/// `UnindexedAccountEvent::stream_terminated` directly and does not funnel through this helper.)
/// The send is best-effort: if the consumer already dropped the receiver it is a silent no-op —
/// which is the consumer-initiated-drop case, deliberately *not* signalled (there is no one left
/// to deliver to).
//
// Gated to the venues that send terminal events through an mpsc channel from a spawned stream task,
// so the crate's default-empty feature set does not warn this as unused (mirrors `parse_env_bool`
// below). The Mock client is always compiled but is excluded by design — see the note above.
#[cfg(any(
    feature = "alpaca",
    feature = "binance",
    feature = "ibkr",
    feature = "hyperliquid"
))]
pub(crate) fn emit_stream_terminated(
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    exchange: ExchangeId,
    reason: StreamTerminationReason,
) {
    let _ = tx.send(UnindexedAccountEvent::stream_terminated(exchange, reason));
}

/// Parse a boolean environment-variable value using the single cross-venue policy.
///
/// Accepts only `"true"` / `"false"` (case-insensitive, surrounding whitespace trimmed); every other
/// value returns `None` so the caller can surface an explicit "must be true or false" error rather
/// than silently coercing. Deliberately does **not** accept `"1"`/`"0"` or other truthy spellings —
/// one strict, unambiguous spelling shared by every venue's `from_env` (Alpaca `ALPACA_PAPER`,
/// Binance `BINANCE_TESTNET`, Hyperliquid `HYPERLIQUID_TESTNET`) keeps the network-selection toggle
/// impossible to misread.
//
// Gated to the venues that read env-bool toggles so the crate's default-empty feature set does not
// warn this as unused.
#[cfg(any(feature = "alpaca", feature = "binance", feature = "hyperliquid"))]
pub(crate) fn parse_env_bool(value: &str) -> Option<bool> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, From)]
#[non_exhaustive]
pub enum AccountEventKind<ExchangeKey, AssetKey, InstrumentKey> {
    /// Full [`AccountSnapshot`] - replaces all existing state.
    Snapshot(AccountSnapshot<ExchangeKey, AssetKey, InstrumentKey>),

    /// Single [`AssetBalance`] snapshot - replaces existing balance state.
    ///
    /// Sourced from a REST account snapshot: carries the **full** balance including any per-asset
    /// margin debt (`borrowed`/`interest`). This is the authoritative source for debt totals.
    BalanceSnapshot(Snapshot<AssetBalance<AssetKey>>),

    /// Single [`AssetBalanceUpdate`] - applies a WS partial (`free`/`locked` only).
    ///
    /// Sourced from an exchange WS user-data stream (e.g. Binance `outboundAccountPosition`). It
    /// carries **no** margin debt, so applying it updates `free`/`locked` while **preserving** any
    /// existing [`MarginDetails`](balance::MarginDetails) — debt cannot be silently clobbered by a
    /// stream update. Debt totals remain as fresh as the last [`BalanceSnapshot`](Self::BalanceSnapshot)
    /// or [`MarginDebt`](Self::MarginDebt).
    BalanceStreamUpdate(Snapshot<AssetBalanceUpdate<AssetKey>>),

    /// Live per-instrument isolated-margin balance update (`free`/`locked` of one asset of a pair).
    ///
    /// The stream counterpart of [`InstrumentAccountSnapshot::isolated`] for venues with per-pair
    /// isolated sub-accounts (e.g. Binance isolated margin). Carries a point-in-time `free`/`locked`
    /// **snapshot** of one of the pair's assets — NOT a delta — keyed by instrument as well as
    /// asset, because isolated balances are per-`(pair, asset)` and cannot be folded into the
    /// asset-keyed balance state without collision (see [`InstrumentBalanceUpdate`]).
    ///
    /// The engine deliberately does **not** store this (the per-asset balance state is informational
    /// only and the engine never reads it for sizing/gating); a consumer reads it off the account
    /// event feed. A pair's debt arrives apart, as a [`MarginDebt`](Self::MarginDebt) naming the
    /// pair, from a venue that streams it.
    InstrumentBalanceUpdate(InstrumentBalanceUpdate<AssetKey, InstrumentKey>),

    /// One asset's full balance in a pair's isolated sub-account, debt included, read over REST.
    ///
    /// The per-instrument counterpart of [`BalanceSnapshot`](Self::BalanceSnapshot), and the event
    /// form of one side of [`InstrumentAccountSnapshot::isolated`]: an account stream that
    /// reconnects by itself reads its isolated pairs' balances and emits one of these for each
    /// pair's base and quote, so a change it missed while disconnected is restated. Like
    /// [`InstrumentBalanceUpdate`](Self::InstrumentBalanceUpdate), the engine does not store it.
    InstrumentBalanceSnapshot(InstrumentBalanceSnapshot<AssetKey, InstrumentKey>),

    /// Single [`Order`](order::Order) snapshot - used to upsert existing order state if it's more recent.
    ///
    /// This variant covers general order updates, and open order responses. The
    /// [`OrderReport`] says which of the order's terms are the venue's current values; the
    /// others may echo the placement.
    OrderSnapshot(Snapshot<OrderReport<ExchangeKey, AssetKey, InstrumentKey>>),

    /// Response to an [`OrderRequestCancel<ExchangeKey, InstrumentKey>`](order::request::OrderRequestOpen).
    OrderCancelled(OrderResponseCancel<ExchangeKey, AssetKey, InstrumentKey>),

    /// Answer to an [`OrderRequestAmend`](order::request::OrderRequestAmend): the order as the
    /// venue amended it, or why it was not amended.
    ///
    /// The engine's `ExecutionManager` emits it once per amend it sends. The account stream may
    /// also report the amended order as an [`OrderSnapshot`](Self::OrderSnapshot); that does not
    /// stand in for this answer.
    OrderAmended(OrderResponseAmend<ExchangeKey, AssetKey, InstrumentKey>),

    /// [`Order<ExchangeKey, InstrumentKey, Open>`](order::Order) partial or full-fill.
    ///
    /// The fee asset (`AssetKey`) may be the quote asset, base asset, or a third-party
    /// asset (e.g., BNB on Binance). Use `fees.fees_quote` for quote-equivalent value
    /// when available.
    Trade(Trade<AssetKey, InstrumentKey>),

    /// The account event stream has ended; no further events will arrive on it.
    ///
    /// This is the in-band, programmatic signal that a stream died — delivered on the **same**
    /// account feed as every other event rather than being inferred from channel EOF or read from
    /// logs. The [`StreamTerminationReason`] distinguishes a venue that exhausted its reconnect
    /// budget from an unrecoverable error, so the consumer can apply its own recovery policy
    /// (re-establish the stream, re-sync via REST, halt trading). The library reports *that* and
    /// *why* the stream ended; it does not prescribe the response.
    ///
    /// Only terminations deliverable while the consumer is still listening are signalled: a
    /// consumer-initiated drop closes the receiver, so there is no one left to deliver to (see
    /// [`StreamTerminationReason`] for the deliverable-only rationale).
    StreamTerminated(StreamTerminationReason),

    /// A simulated venue's state at this point in its account stream: every event the venue sent
    /// before this one is in it, and none sent after.
    ///
    /// Sent only by a simulated venue, when asked for a checkpoint (for a paper venue, through
    /// the `rustrade` crate's `PaperVenue::checkpoint`). No live venue sends one. Its place in the
    /// stream is what makes it useful: a consumer that has applied every event before it holds
    /// state consistent with the snapshot it carries. The `rustrade` engine answers it with its
    /// own positions at that point.
    ///
    /// Boxed, because a snapshot is large and a checkpoint rare.
    VenueCheckpoint(Box<exchange::mock::venue::VenueCheckpoint>),

    /// Fill recovery gave up on a span of fills: fills in it may not have been delivered.
    ///
    /// Sent by venues that recover missed fills after a reconnect (Binance Spot and Margin,
    /// Alpaca) when a recovery read fails for good, once per failed read. The stream carries on.
    /// The engine logs it and changes no state; reconciling is the consumer's policy. See
    /// [`FillRecoveryGap`] for what the span covers and how to read it again.
    FillRecoveryGaveUp(FillRecoveryGap<InstrumentKey>),

    /// A trade delivered earlier was busted or corrected by the venue.
    ///
    /// The earlier [`Trade`](Self::Trade) is not withdrawn, so state built on it is wrong until
    /// the consumer applies this. The engine logs it and changes no state; reversing the trade is
    /// the consumer's policy. See [`TradeAmendment`](trade::TradeAmendment).
    TradeAmended(trade::TradeAmendment<AssetKey, InstrumentKey>),

    /// An attempt to re-initialise the account stream after it ended failed. Attempts continue
    /// with backoff.
    ///
    /// Sent by a consumer that re-initialises the account stream itself, such as the `rustrade`
    /// crate's `ExecutionManager`, once per failed attempt and in order with the other account
    /// events. It reports that the account link is still down, so it is not evidence the link is
    /// up. The engine logs it and changes no state. How long to keep waiting, and whether to halt
    /// or alert, is the consumer's policy. See [`AccountReinitFailure`](error::AccountReinitFailure).
    ReinitFailed(error::AccountReinitFailure<AssetKey, InstrumentKey>),

    /// Cash moved into or out of the account other than by a trade: funding, interest, a borrow
    /// fee or a rebate, as the venue posted it.
    ///
    /// A flow is a delta, signed positive when the account received it. The engine adds a flow
    /// attributed to an instrument to the `carry` of that instrument's open position (see
    /// `Position::carry` in `rustrade`), and applies none to balances: the venue's balances already
    /// include what it has posted. See [`CashFlow`] for which venues send it.
    CashFlow(cash_flow::CashFlow<AssetKey, InstrumentKey>),

    /// The venue reported a change in the account's margin or liquidation state: a margin call, a
    /// liquidation warning, a liquidation under way, or that one of those no longer holds.
    ///
    /// A notice changes no balance or position. The engine logs it, at `warn` when
    /// [`NoticeKind::is_escalation`] and at `info` otherwise, and changes no state; what to do
    /// about it is the consumer's policy. A notice sent while the stream was disconnected is not
    /// recovered. See [`AccountNotice`] for which venues send it.
    Notice(notice::AccountNotice<InstrumentKey>),

    /// What a margin account owes in one asset changed: a borrow, a repay or an interest charge.
    ///
    /// Carries the principal and interest owed **after** the change, both totals, so applying one
    /// replaces the debt held and applying it twice changes nothing. The engine applies an update
    /// that names no instrument to the asset's [`Balance::margin`](balance::Balance::margin),
    /// ordered by its time against earlier debt alone, and leaves `free`/`locked` as they are. An
    /// update that names an isolated pair changes no engine state; a consumer reads it off the
    /// account event feed. See [`MarginDebtUpdate`] for which venues
    /// send it.
    MarginDebt(margin_debt::MarginDebtUpdate<AssetKey, InstrumentKey>),

    /// The [`cancel_after`](order::request::RequestOpen::cancel_after) of an order ran out.
    ///
    /// Sent by the driver that sent the order, such as the `rustrade` crate's `ExecutionManager`
    /// or its simulation runner, never by a venue, so it is not evidence the account link is up.
    /// The engine cancels what is left of the order, and reports what it did; see
    /// [`OrderDeadline`](order::deadline::OrderDeadline).
    OrderDeadline(order::deadline::OrderDeadline<ExchangeKey, InstrumentKey>),

    /// The venue applied a corporate action, such as a stock split, to an instrument.
    ///
    /// Sent only by a simulated venue, as it applies the action: after the fills and order reports
    /// from before it, and before those of the orders it cancelled or adjusted for it. The
    /// `rustrade` engine applies the action to its own state from this event, so each report is
    /// taken on the scale it was made on. No live client sends one. See [`VenueCorporateAction`].
    ///
    /// [`VenueCorporateAction`]: corporate_action::VenueCorporateAction
    CorporateAction(corporate_action::VenueCorporateAction<InstrumentKey>),

    /// A client lost its account connection, or has it back, while this stream stayed open.
    ///
    /// Sent by a client that restores its own connection. The engine sets the account's health
    /// from it, and calls its `OnDisconnectStrategy` on each loss. See [`AccountConnection`].
    Connection(AccountConnection),
}

/// What a client that restores its own account connection reports about it, as
/// [`AccountEventKind::Connection`].
///
/// # Contract for a client
/// - Send [`Lost`](Self::Lost) once per outage, not once per failed attempt, before the first
///   attempt to reconnect.
/// - Send [`Restored`](Self::Restored) once after each `Lost`, or end the stream.
/// - Send neither for the connection the stream opens with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum AccountConnection {
    /// The connection is down, and the client is restoring it. Fills and order updates may be
    /// missing until [`Restored`](Self::Restored).
    ///
    /// Sent when the client finds the connection down. A connection that fell silent is found only
    /// by a missed heartbeat, so the outage may have begun earlier. Events can still arrive before
    /// `Restored`: what the client recovers, and the new connection's own events.
    Lost,

    /// The connection is back, and the client has finished recovering what it missed.
    ///
    /// Everything the client recovers comes before this. A span of fills it gave up on was
    /// reported as [`FillRecoveryGaveUp`](AccountEventKind::FillRecoveryGaveUp) where the client
    /// can tell; its docs say what it recovers.
    Restored,
}

impl<ExchangeKey, AssetKey, InstrumentKey> AccountEvent<ExchangeKey, AssetKey, InstrumentKey>
where
    AssetKey: Eq,
    InstrumentKey: Eq,
{
    pub fn snapshot(self) -> Option<AccountSnapshot<ExchangeKey, AssetKey, InstrumentKey>> {
        match self.kind {
            AccountEventKind::Snapshot(snapshot) => Some(snapshot),
            _ => None,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Constructor,
)]
pub struct AccountSnapshot<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> {
    pub exchange: ExchangeKey,
    pub balances: Vec<AssetBalance<AssetKey>>,
    pub instruments: Vec<InstrumentAccountSnapshot<ExchangeKey, AssetKey, InstrumentKey>>,
}

/// serde `default` for an `Option` field whose inner type is generic — returns `None` without
/// requiring the inner type to be `Default` (see the `isolated` field below).
fn none_option<T>() -> Option<T> {
    None
}

/// One instrument's slice of an [`AccountSnapshot`]: its orders, and its position or isolated
/// balances where the venue has them.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Constructor,
)]
pub struct InstrumentAccountSnapshot<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> {
    pub instrument: InstrumentKey,
    /// Orders the venue reported for this instrument, keyed by the `ClientOrderId` the order was
    /// placed with where the venue reports it.
    ///
    /// Whether this is **every** order open at the venue is stated by
    /// [`orders_complete`](Self::orders_complete), not implied by the list. Each
    /// [`OrderReport`] says which of its order's terms the venue stated.
    #[serde(default = "Vec::new")]
    pub orders: Vec<OrderReport<ExchangeKey, AssetKey, InstrumentKey>>,
    /// `true` only when [`orders`](Self::orders) lists every order open at the venue for this
    /// instrument when it was read, each under the `ClientOrderId` it was placed with.
    ///
    /// A consumer may then read an order's **absence** as "no longer open": it filled, was
    /// cancelled or expired. The engine does exactly that, retiring a tracked order a complete
    /// list omits. A wrong `true` therefore retires live orders, so a client sets it only when
    /// nothing can be missing:
    /// - the read covered every open order, with no page cap or partial result;
    /// - no open order was dropped on conversion;
    /// - each order carries the id it was placed with, so a tracked order can be found in it.
    ///
    /// `false` claims nothing about absent orders, and is the default for a snapshot that does not
    /// say.
    #[serde(default)]
    pub orders_complete: bool,
    /// The venue's position in this instrument, for any instrument whose holding the venue
    /// tracks separately from cash balances: perpetuals, futures, options, and equities (e.g.
    /// Alpaca).
    ///
    /// [`PositionReport::Unreported`] when the venue does not report positions, for holdings
    /// reported as asset balances instead, such as spot crypto, and when the read could not
    /// establish the position. [`PositionReport::Flat`] is a claim that the venue holds none, so
    /// a client reports it only when it read every position the venue has for the instrument. See
    /// each client's `account_snapshot` for what it reports.
    ///
    /// A client that reports positions lists each instrument it was asked for whose position it
    /// can establish, flat ones included. An instrument it leaves out, like one it reports as
    /// `Unreported`, is unknown, never flat: a client can be unable to establish a position (see
    /// its `account_snapshot`). Asked for all instruments (an empty list), it may list only those
    /// with something to report.
    #[serde(default, skip_serializing_if = "PositionReport::is_unreported")]
    pub position: PositionReport,
    /// Per-pair isolated-margin balances and risk, for venues with isolated sub-accounts
    /// (e.g. Binance isolated margin). `None` for cross margin, spot, and all other contexts.
    ///
    /// Surfaced here — attached to the instrument — rather than folded into the asset-keyed
    /// [`AccountSnapshot::balances`] because isolated sub-accounts are per-`(pair, asset)`: the same
    /// asset (e.g. `USDT`) in two isolated pairs is a separate pool, which the asset-keyed balance
    /// model cannot represent without collision. The engine does not store this; a consumer reads
    /// it off the snapshot to compose per-pair risk. See [`IsolatedInstrumentState`].
    ///
    // `default = "none_option"` (not a bare `#[serde(default)]`) avoids serde inferring a spurious
    // `AssetKey: Default` bound: a bare default on a generic-typed field conservatively requires the
    // field type to be `Default` (the `position` field escapes this only because `PositionReport` is
    // concrete). Naming a function makes serde *call* it instead, requiring only `AssetKey: Deserialize`.
    #[serde(default = "none_option", skip_serializing_if = "Option::is_none")]
    pub isolated: Option<IsolatedInstrumentState<AssetKey>>,
}

/// Per-pair isolated-margin state attached to an [`InstrumentAccountSnapshot`].
///
/// Binance isolated margin (and other CEX isolated/per-pair sub-accounts) hold balances
/// per-`(pair, asset)`, not per-asset, so they are surfaced attached to the instrument rather than
/// in the asset-keyed [`AccountSnapshot::balances`]. A consumer composes per-pair risk from `base`,
/// `quote`, and `risk`.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Constructor,
)]
pub struct IsolatedInstrumentState<AssetKey = AssetIndex> {
    /// Base-asset balance of the pair's isolated sub-account (carries per-asset debt).
    pub base: AssetBalance<AssetKey>,
    /// Quote-asset balance of the pair's isolated sub-account (carries per-asset debt).
    pub quote: AssetBalance<AssetKey>,
    /// Per-pair risk metrics — snapshot-fresh, not live (see [`IsolatedMarginRisk`]).
    pub risk: IsolatedMarginRisk,
}

/// Per-pair isolated-margin risk metrics, surfaced on [`IsolatedInstrumentState`].
///
/// Every field is `Option` — a venue may omit any given metric, and a missing metric must not
/// drop the surrounding balance snapshot.
///
/// # Freshness
/// These are **snapshot-only**: authoritative as of the last `account_snapshot` and refreshed on
/// snapshot. Unlike balances, there is **no live-stream twin** — the WS `outboundAccountPosition`
/// frame carries no margin-level / liquidation data. Where a venue sends a margin-level notice for
/// an isolated pair, that is the live signal for risk crossing a threshold (surfaced as an
/// [`AccountEventKind::Notice`], not accumulated here). Binance does not: its `marginLevelChange`
/// is for the cross account only, so an isolated pair's risk is known only as fresh as the last
/// snapshot, which the caller reads again as often as it needs, for example after the pair's order
/// and balance events.
#[derive(
    Debug,
    Copy,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Deserialize,
    Serialize,
    Constructor,
)]
pub struct IsolatedMarginRisk {
    /// Margin level of the isolated pair (collateral-to-debt ratio); higher is safer.
    pub margin_level: Option<Decimal>,
    /// Margin ratio of the isolated pair.
    pub margin_ratio: Option<Decimal>,
    /// Estimated liquidation price for the isolated pair.
    pub liquidation_price: Option<Decimal>,
}

/// Live per-instrument isolated-margin balance update payload (the
/// [`AccountEventKind::InstrumentBalanceUpdate`] counterpart of [`IsolatedInstrumentState`]).
///
/// Carries a point-in-time `free`/`locked` **snapshot** of one asset (the pair's base or its
/// quote) in the pair's isolated sub-account — NOT a delta. It is the per-instrument counterpart of
/// [`AccountEventKind::BalanceStreamUpdate`]: one event per asset, so a venue frame that lists only
/// the asset that changed yields one event, and a frame listing both yields two. Apply each one
/// to the `(instrument, asset)` it names and leave the pair's other asset as it was. Which side
/// it is follows from comparing [`AssetBalanceUpdate::asset`] with the instrument's base and
/// quote. The two events from one frame share a `time_exchange` but arrive separately, so a
/// consumer can see one side updated before the other.
///
/// It carries no debt, so applying it keeps `free`/`locked` live while preserving any known
/// per-asset debt (use [`Balance::apply_stream_update`](balance::Balance::apply_stream_update)).
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Constructor,
)]
pub struct InstrumentBalanceUpdate<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// Instrument (isolated pair) the update applies to.
    pub instrument: InstrumentKey,
    /// `free`/`locked` of one of the pair's assets in its isolated sub-account.
    pub balance: AssetBalanceUpdate<AssetKey>,
}

/// One asset's full balance in a pair's isolated sub-account, debt included (the
/// [`AccountEventKind::InstrumentBalanceSnapshot`] payload).
///
/// The balance replaces what is held for the `(instrument, asset)` it names, debt included, as far
/// as it is at least as recent; the pair's other asset is unaffected. Its `time_exchange` is a
/// REST read's, so it errs early (see [`AssetBalance::time_exchange`]).
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Constructor,
)]
pub struct InstrumentBalanceSnapshot<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// Instrument (isolated pair) the balance is held in.
    pub instrument: InstrumentKey,
    /// The full balance of one of the pair's assets in its isolated sub-account.
    pub balance: AssetBalance<AssetKey>,
}

impl<ExchangeKey, AssetKey, InstrumentKey> AccountSnapshot<ExchangeKey, AssetKey, InstrumentKey> {
    pub fn time_most_recent(&self) -> Option<Timestamp> {
        let order_times = self.instruments.iter().flat_map(|instrument| {
            instrument
                .orders
                .iter()
                .filter_map(|report| report.order.state.time_exchange())
        });
        let balance_times = self.balances.iter().map(|balance| balance.time_exchange);

        order_times.chain(balance_times).max()
    }

    pub fn assets(&self) -> impl Iterator<Item = &AssetKey> {
        self.balances.iter().map(|balance| &balance.asset)
    }

    pub fn instruments(&self) -> impl Iterator<Item = &InstrumentKey> {
        self.instruments.iter().map(|snapshot| &snapshot.instrument)
    }
}

// Both tests exercise the feature-gated `emit_stream_terminated`, so this module compiles under the
// same venue features — no feature → no function → no test for it.
#[cfg(all(
    test,
    any(
        feature = "alpaca",
        feature = "binance",
        feature = "ibkr",
        feature = "hyperliquid"
    )
))]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    /// The shared terminal-emit helper every venue connector funnels through must deliver an
    /// in-band [`AccountEventKind::StreamTerminated`] carrying the given exchange and reason.
    #[test]
    fn emit_stream_terminated_delivers_event_in_band() {
        let (tx, mut rx) = mpsc::unbounded_channel::<UnindexedAccountEvent>();
        let reason = StreamTerminationReason::ReconnectBudgetExhausted {
            attempts: 7,
            last_error: "socket reset".to_string(),
        };

        emit_stream_terminated(&tx, ExchangeId::BinanceSpot, reason.clone());

        let event = rx.try_recv().expect("expected a terminal event");
        assert_eq!(event.exchange, ExchangeId::BinanceSpot);
        assert!(
            matches!(event.kind, AccountEventKind::StreamTerminated(r) if r == reason),
            "expected StreamTerminated carrying the supplied reason",
        );
    }

    /// A failed re-init survives a serde round trip, so audit and replay keep it, error and all.
    #[test]
    fn a_reinit_failure_round_trips_through_serde() {
        use crate::error::{
            AccountReinitFailure, AccountStreamInitError, ClientError, ConnectivityError,
        };

        let event = AccountEvent::new(
            ExchangeIndex::new(0),
            AccountEventKind::ReinitFailed(AccountReinitFailure::new(
                3,
                AccountStreamInitError::Client(ClientError::Connectivity(
                    ConnectivityError::Timeout,
                )),
            )),
        );

        let json = serde_json::to_string(&event).unwrap();
        let decoded: AccountEvent = serde_json::from_str(&json).unwrap();

        assert_eq!(decoded, event);
    }

    /// Per the D6 consumer-drop decision, emitting after the consumer dropped the receiver is a
    /// best-effort silent no-op — it must not panic (there is no one left to deliver to).
    #[test]
    fn emit_stream_terminated_is_noop_when_receiver_dropped() {
        let (tx, rx) = mpsc::unbounded_channel::<UnindexedAccountEvent>();
        drop(rx);

        // Must not panic even though the send is dropped on the floor.
        emit_stream_terminated(
            &tx,
            ExchangeId::HyperliquidPerp,
            StreamTerminationReason::Error("stream closed".to_string()),
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod account_snapshot_tests {
    use super::*;
    use crate::{
        balance::Balance,
        order::{
            Order, OrderKey, OrderKind, TimeInForce,
            id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
            state::{Open, OrderState},
        },
    };
    use rust_decimal_macros::dec;
    use rustrade_instrument::Side;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::new(seconds, 0).unwrap()
    }

    fn snapshot(order_time: Option<i64>, balance_time: Option<i64>) -> AccountSnapshot {
        let orders = order_time.map(|seconds| {
            OrderReport::state_only(Order {
                key: OrderKey::new(
                    ExchangeIndex::new(0),
                    InstrumentIndex::new(0),
                    StrategyId::new("strategy"),
                    ClientOrderId::new("cid"),
                ),
                side: Side::Buy,
                price: Some(dec!(100)),
                quantity: dec!(1),
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                state: OrderState::active(Open::new(
                    VenueOrderId::Assigned(OrderId::new("1")),
                    at(seconds),
                    dec!(0),
                )),
            })
        });
        let balances = balance_time.map(|seconds| {
            AssetBalance::new(
                AssetIndex::new(0),
                Balance::new(dec!(1), dec!(1)),
                at(seconds),
            )
        });
        AccountSnapshot::new(
            ExchangeIndex::new(0),
            balances.into_iter().collect(),
            vec![InstrumentAccountSnapshot::new(
                InstrumentIndex::new(0),
                orders.into_iter().collect(),
                true,
                PositionReport::Unreported,
                None,
            )],
        )
    }

    /// The most recent time is the latest of every order's and every balance's.
    #[test]
    fn time_most_recent_is_the_latest_order_or_balance_time() {
        assert_eq!(
            snapshot(Some(20), Some(10)).time_most_recent(),
            Some(at(20))
        );
        assert_eq!(
            snapshot(Some(10), Some(20)).time_most_recent(),
            Some(at(20))
        );
        assert_eq!(snapshot(None, None).time_most_recent(), None);
    }
}
