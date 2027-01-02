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

//! # rustrade
//! A Rust framework for live trading, paper trading and backtesting. The same
//! [`Engine`](engine::Engine) and strategy run against live venues, a paper venue or a simulated
//! one.
//!
//! ## Overview
//! The [`Engine`](engine::Engine) processes market data, account events and commands from external
//! processes, and can trade on many exchanges at once. Algorithmic order generation can be turned
//! on and off while it runs, and external processes can issue commands such as closing all
//! positions, opening orders or cancelling them.
//!
//! Its main components:
//! * [`Engine`](engine::Engine), with plug-in [`strategy`] and [`RiskManager`](risk::RiskManager)
//!   components.
//! * [`EngineState`](engine::state::EngineState): the engine's view of balances, positions, orders
//!   and market data, kept in indexed collections with constant-time lookups.
//! * [`strategy`] interfaces for customising the engine's behaviour:
//!   [`AlgoStrategy`](strategy::algo::AlgoStrategy),
//!   [`ClosePositionsStrategy`](strategy::close_positions::ClosePositionsStrategy),
//!   [`OnDisconnectStrategy`](strategy::on_disconnect::OnDisconnectStrategy),
//!   [`CashFlowAttributionStrategy`](strategy::cash_flow_attribution::CashFlowAttributionStrategy)
//!   and others.
//! * [`RiskManager`](risk::RiskManager): checks the orders a strategy generates, and may refuse
//!   them.
//! * [`execution`]: routes the engine's requests to live venue clients from `rustrade-execution`,
//!   or to a simulated venue for paper trading and backtests.
//! * [`backtest`]: runs strategies over historical market data, one at a time or many at once.
//! * [`statistic`]: performance summaries (PnL, Sharpe, Sortino, drawdown and others).
//!
//! ## Getting started
//! See the [examples](https://github.com/Niqnil/rustrade/tree/main/rustrade/examples).
//!
//! ## Dependency security
//! Your build resolves rustrade's dependencies itself, so the 7-day wait this repository applies to
//! new dependency releases protects only its own builds, not yours. Most malicious releases are
//! found and yanked within hours. For the same protection, set a minimum release age in your
//! Cargo config (Cargo 1.100 or later; older Cargo ignores the key):
//!
//! ```toml
//! # ~/.cargo/config.toml, or .cargo/config.toml in your project
//! [registry]
//! global-min-publish-age = "7 days"
//! ```
//!
//! If you build an application, commit its `Cargo.lock` as well, so a dependency changes only
//! when you update it.

// Silence unused_crate_dependencies for dev-dependencies used only in tests
#[cfg(test)]
use criterion as _;
#[cfg(test)]
use loom as _;
#[cfg(test)]
use serde_json as _;

use crate::{
    engine::{command::Command, state::trading::TradingState},
    execution::AccountStreamEvent,
};
use derive_more::{Constructor, From};
use jiff::Timestamp;
use rustrade_data::{
    event::{DataKind, MarketEvent},
    streams::consumer::MarketStreamEvent,
};
use rustrade_execution::AccountEvent;
use rustrade_instrument::{
    asset::AssetIndex, exchange::ExchangeIndex, instrument::InstrumentIndex,
};
use rustrade_integration::Terminal;
use serde::{Deserialize, Serialize};
use shutdown::Shutdown;
use smol_str::SmolStr;

/// Re-export of [`SplitRoundingPolicy`] so callers can construct
/// [`EngineEvent::CorporateAction`] without depending on the engine's internal module layout.
pub use crate::engine::state::position::SplitRoundingPolicy;

/// Re-export of the corporate-action public API so callers can build and handle
/// [`EngineEvent::CorporateAction`] without a direct `rustrade_instrument` dependency — mirroring
/// the [`SplitRoundingPolicy`] re-export above. [`CorporateActionKind`] is the event's market-fact
/// `kind`, [`SplitRatio`]/[`InvalidSplitRatio`] are its validated ratio and construction error,
/// [`SplitAdjustmentKind`] is the OCC option classification, and [`split_event_instant`] resolves an
/// effective date to the event's `effective_time` ([`split_effective_instant`] is for comparing with
/// bars keyed by their open).
pub use rustrade_instrument::corporate_action::{
    CorporateActionKind, InvalidSplitRatio, SplitAdjustmentKind, SplitRatio,
    split_effective_instant, split_event_instant,
};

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
/// assert_eq!(rustrade::VERSION, env!("CARGO_PKG_VERSION"));
/// ```
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Algorithmic trading `Engine`, and entry points for processing input `Events`.
///
/// eg/ `Engine`, `run`, `process_with_audit`, etc.
pub mod engine;

/// Defines every error this crate returns.
pub mod error;

/// Components for initialising multi-exchange execution, routing `ExecutionRequest`s and other
/// execution logic.
pub mod execution;

/// Provides default `tracing` logging initialisers.
pub mod logging;

/// RiskManager interface for reviewing and optionally filtering algorithmic cancel and open
/// order requests.
pub mod risk;

/// Statistical algorithms for analysing datasets, financial metrics and financial summaries.
///
/// eg/ `TradingSummary`, `TearSheet`, `SharpeRatio`, etc.
pub mod statistic;

/// Strategy interfaces for generating algorithmic orders, closing positions, and performing
/// `Engine` actions on disconnect / trading disabled.
pub mod strategy;

/// Utilities for initialising and interacting with a full trading system.
pub mod system;

/// Backtesting utilities.
pub mod backtest;

pub mod recording;

/// Traits and types related to component shutdowns.
pub mod shutdown;

/// A timed value.
///
/// Ordering is intentionally not provided: a whole-struct order must compare either value-first
/// (sorting `Vec<Timed<_>>` by value, not chronology) or time-first (collapsing same-instant
/// entries in ordered collections despite differing values) — both are footguns. Sort explicitly
/// on the field you mean, e.g. `events.sort_by_key(|timed| timed.time)`.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Default, Deserialize, Serialize, Constructor)]
pub struct Timed<T> {
    pub value: T,
    pub time: Timestamp,
}

/// Default [`Engine`](engine::Engine) event that encompasses market events, account/execution
/// events, and `Engine` commands.
///
/// Note that the `Engine` can be configured to process custom events.
///
/// `#[non_exhaustive]`: new engine-driven event variants (e.g. corporate actions beyond stock
/// splits) can be added without breaking downstream exhaustive matches. External matchers must
/// carry a wildcard arm.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, From)]
#[non_exhaustive]
pub enum EngineEvent<
    MarketKind = DataKind,
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> {
    Shutdown(Shutdown),
    Command(Command<ExchangeKey, AssetKey, InstrumentKey>),
    TradingStateUpdate(TradingState),
    Account(AccountStreamEvent<ExchangeKey, AssetKey, InstrumentKey>),
    Market(MarketStreamEvent<InstrumentKey, MarketKind>),

    /// Signal that an option or future contract has expired and settlement should be computed.
    ///
    /// The library handles: cancelling open orders, computing the settlement price (intrinsic
    /// value for an option, or zero for a long option set to lapse, the last price for a future),
    /// synthesising a closing fill, and setting
    /// the `expiration_processed` flag. For an instrument whose
    /// [`ExpiryHandling`](engine::state::instrument::ExpiryHandling) is `Venue`, it synthesises no
    /// fill: the venue's own trades close the positions.
    ///
    /// **Caller obligation**: inject this event when `Timestamp::now() >= contract.expiry`, and
    /// only for an instrument that expires. One that never expires (`Spot`, `Perpetual`, `Cfd`),
    /// or a key the engine was not built with, is rejected without touching any state, with an
    /// [`EngineOutput::ContractExpiryNotSettled`](engine::EngineOutput::ContractExpiryNotSettled)
    /// output. The handler is idempotent — duplicate events for the same instrument are safe.
    ///
    /// Note: `From` is skipped here because the generic `InstrumentKey` parameter
    /// would conflict with the `From<Shutdown>` impl when `InstrumentKey = Shutdown`.
    /// Construct this variant directly: `EngineEvent::ContractExpiry(key)`.
    #[from(skip)]
    ContractExpiry(InstrumentKey),

    /// Signal that a corporate action (e.g. a stock split) has taken effect on an instrument and
    /// the engine's internal position(s) must be adjusted to match.
    ///
    /// Positions are fill-derived: even in live trading a broker applying a split overnight does
    /// **not** fix the engine's internal `quantity`/`price_entry_average`/`pnl_unrealised`, which
    /// stay on the pre-split scale until something explicitly adjusts them. This event is that
    /// explicit adjustment, used identically in backtest and live.
    ///
    /// The handler is idempotent, keyed on `id` alone (see below), and adjusts **every** open
    /// position for `instrument` (one in netting mode, N in hedging mode). It cancels no resting
    /// order and sends nothing: a venue adjusts or cancels resting orders by its own rule. It
    /// rescales the engine's view of each tracked order exactly, takes the venue's next report of
    /// each as the venue's word on the split, and lists the orders, with their terms before and
    /// after, in an observable output.
    ///
    /// # Fields
    /// - `id`: a caller-assigned **unique** action identifier (e.g. `"AAPL-2026-06-20-split"`).
    ///   This is the **sole** idempotency key — the handler records processed `id`s per instrument
    ///   and skips (with a warning) any `id` it has already seen.
    /// - `instrument`: the key whose position(s) are adjusted. For a stock split this is the
    ///   underlying equity key; option positions on that underlying are **not** adjusted here and
    ///   are surfaced via a separate observable output.
    /// - `kind`: the market fact (e.g. [`CorporateActionKind::StockSplit`] carrying the ratio).
    /// - `policy`: how to round a fractional resulting **equity** share count
    ///   ([`SplitRoundingPolicy`]) — broker-specific, no default. Governs the **equity** leg only;
    ///   option contract counts are whole integers and are never floored, so a standard option
    ///   adjustment is exact regardless of this `policy`. A simulated venue the event is routed to
    ///   rounds its balances and adjusted orders by the same `policy`.
    /// - `effective_time`: the first instant the instrument trades at the new scale. Every price
    ///   the engine holds from before it is restated with the positions, and one from that instant
    ///   or later is left alone (see
    ///   [`InstrumentDataState::apply_split`](engine::state::instrument::data::InstrumentDataState::apply_split)),
    ///   so in live a split that arrives after its first post-split print still marks positions
    ///   right. In backtest the [`HistoricalClock`](engine::clock::HistoricalClock) also advances
    ///   to this instant, so the adjustment is stamped and ordered exactly (no look-ahead).
    ///
    /// # Caller obligations
    /// - Assign a unique `id` per action.
    /// - Resolve the ticker to the engine's `InstrumentKey`. A key the engine was not built with
    ///   is rejected without touching any state, with an
    ///   [`EngineOutput::UnsupportedCorporateAction`](engine::EngineOutput::UnsupportedCorporateAction)
    ///   carrying
    ///   [`UnknownInstrument`](engine::UnsupportedCorporateActionReason::UnknownInstrument); a valid
    ///   key for the wrong instrument cannot be detected.
    /// - Supply the `policy` (matching the broker's rounding behaviour) and a resolved
    ///   `effective_time` (see [`split_event_instant`]). It must come after every observation at
    ///   the old scale: a backtest gives the venue the action before a market event at the same
    ///   instant, and the engine a `from_venue` leg later, so a bar closing then or later at the
    ///   old scale would put its old price on the split position. Some providers' daily bars close
    ///   well into the next day: see that function's "When to override".
    /// - **Inject once**, after the broker has applied the action, before processing new fills on
    ///   the post-split scale.
    /// - **Not for a simulated venue's instrument in paper trading.** That venue announces an
    ///   action it applies on its account stream, as an
    ///   [`AccountEventKind::CorporateAction`](rustrade_execution::AccountEventKind::CorporateAction),
    ///   and the engine handles that as it does this event, except for an open or amend the venue
    ///   has not answered: see
    ///   [`Engine::process_venue_corporate_action`](engine::Engine::process_venue_corporate_action)
    ///   and
    ///   [`PaperVenue::apply_corporate_action`](execution::paper::PaperVenue::apply_corporate_action).
    ///   In a backtest the event goes in the source all the same, and the runner passes it to the
    ///   venue.
    /// - Correct a split applied by mistake as `# Correcting a split` below says, not with a second
    ///   split of `1 / ratio`.
    /// - Do **not** inject a `ratio == 1` no-op "split". It is a non-event, yet it is not silent: it
    ///   still classifies as non-standard and emits `OptionPositionsRequireIdentityChange` for any
    ///   option positions on the underlying, and — under [`SplitRoundingPolicy::Floor`] — it floors
    ///   any pre-existing *fractional* equity `quantity_abs` down to a whole share count, emitting a
    ///   spurious `SplitRemainder` for a sliver no real corporate action disposed. Both are
    ///   misleading noise for what changed nothing.
    ///
    /// # Correcting a split
    /// A split that never took place, or was given the wrong ratio, is undone by a
    /// [`CorporateActionKind::UndoStockSplit`] on the same `instrument`, which names the split's
    /// `id` and has an `id` of its own. To correct a ratio, inject the right split next, under a
    /// third `id` and with the split's true `effective_time`.
    ///
    /// The engine puts back what it recorded at the split: the positions, the strike of each option
    /// it adjusted, and the terms of each order the venue has not reported since. Each instrument's
    /// data state puts back the market it held before the split, but for what it observed since,
    /// with
    /// [`InstrumentDataState::undo_split`](engine::state::instrument::data::InstrumentDataState::undo_split).
    /// The engine reports [`EngineOutput::SplitUndone`](engine::EngineOutput::SplitUndone). Give
    /// the undo the instant it is injected at as its `effective_time`: the split's own is on
    /// record. `policy` is not used.
    ///
    /// The record is part of the engine's state, and of an
    /// [`EngineCheckpoint`](engine::state::position::EngineCheckpoint), so an engine restored from
    /// one can still undo the split: see its `# After a split`.
    ///
    /// Undo a split before trading on it. The undo is refused, with an
    /// [`EngineOutput::UnsupportedCorporateAction`](engine::EngineOutput::UnsupportedCorporateAction)
    /// giving the reason and nothing changed, when:
    /// - the equity, or an option the split adjusted, has traded since
    ///   ([`TradedSinceSplit`](engine::UnsupportedCorporateActionReason::TradedSinceSplit)). A fill
    ///   is on the market's own scale while the position was on the split's, so no undoing gives
    ///   the right position, nor the right realised PnL. Reconcile the position with the venue's,
    ///   or in a backtest correct the split and run again;
    /// - the split rounded a fraction of a share off a position
    ///   ([`SplitDisposedFraction`](engine::UnsupportedCorporateActionReason::SplitDisposedFraction));
    /// - it is not the last one applied to the instrument, or was undone already
    ///   ([`SplitNotLast`](engine::UnsupportedCorporateActionReason::SplitNotLast)), or was never
    ///   applied ([`SplitNotApplied`](engine::UnsupportedCorporateActionReason::SplitNotApplied)).
    ///
    /// What a position was charged or paid while the split stood, such as a holding cost on the
    /// wrong number of shares, stays as the venue booked it.
    ///
    /// # Backtest ordering caveat — inject chronologically
    /// The no-look-ahead guarantee holds only if actions are injected in **chronological order**.
    /// The backtest [`HistoricalClock`](engine::clock::HistoricalClock) advances *monotonically* and
    /// never regresses: it moves to `effective_time` only when that is at or after the clock's
    /// current time. An action injected **out of order** — with an `effective_time` earlier than an
    /// already-processed event — is still **applied**, but its outputs (and any folded
    /// [`PositionExit`](engine::state::position::PositionExited)) are stamped at the clock's
    /// **current** time, not the earlier `effective_time`. The
    /// [`AuxEventSource`](backtest::aux_events::AuxEventSource) contract already requires ascending
    /// `Timed::time` (enforced pre-merge by the backtest harness), so this only bites a caller that
    /// hand-drives the engine or feeds events off-timeline.
    ///
    /// # Missing last price
    /// Unlike [`ContractExpiry`](Self::ContractExpiry) — which bails and is retryable when the
    /// underlying price is unavailable — a split needs no price for its quantity/basis arithmetic.
    /// The adjustment is therefore **applied** and the `id` **recorded** even when the instrument's
    /// last price is unavailable; `pnl_unrealised` is set to zero (with a warning) and corrected on
    /// the next market tick. This event is **not** retryable.
    ///
    /// Note: `From` is skipped here so the variant is always constructed explicitly — the caller
    /// must consciously supply `id`, `policy`, and `effective_time` (it is not derivable from any
    /// single field).
    #[from(skip)]
    CorporateAction {
        /// Caller-assigned unique action identifier; the sole idempotency key.
        id: SmolStr,
        /// The instrument whose open position(s) are adjusted.
        instrument: InstrumentKey,
        /// The corporate-action market fact (e.g. a stock split ratio).
        kind: CorporateActionKind,
        /// How to round a fractional resulting **equity** share count (broker-specific; no
        /// default). Governs the equity leg only — option contract counts are whole and never floored.
        policy: SplitRoundingPolicy,
        /// The resolved instant the adjustment takes effect (drives the backtest clock).
        effective_time: Timestamp,
    },
}

impl<MarketKind, ExchangeKey, AssetKey, InstrumentKey> Terminal
    for EngineEvent<MarketKind, ExchangeKey, AssetKey, InstrumentKey>
{
    /// Only [`Shutdown::Immediate`] is terminal on the event alone.
    ///
    /// [`Shutdown::AfterDrain`] asks the execution side to finish what is in flight first, so it
    /// never ends the run by itself: the `Engine` marks itself draining and stops when the feed
    /// ends, which is what the last `ExecutionManager` closing its channel produces.
    fn is_terminal(&self) -> bool {
        matches!(self, Self::Shutdown(Shutdown::Immediate))
    }
}

impl<MarketKind, ExchangeKey, AssetKey, InstrumentKey>
    EngineEvent<MarketKind, ExchangeKey, AssetKey, InstrumentKey>
{
    /// Stop at once, abandoning anything in flight. See [`Shutdown::Immediate`].
    pub fn shutdown() -> Self {
        Self::Shutdown(Shutdown::Immediate)
    }

    /// Stop once the execution side has finished what is in flight. See [`Shutdown::AfterDrain`].
    pub fn shutdown_after_drain() -> Self {
        Self::Shutdown(Shutdown::AfterDrain)
    }
}

impl<MarketKind, ExchangeKey, AssetKey, InstrumentKey>
    From<AccountEvent<ExchangeKey, AssetKey, InstrumentKey>>
    for EngineEvent<MarketKind, ExchangeKey, AssetKey, InstrumentKey>
{
    fn from(value: AccountEvent<ExchangeKey, AssetKey, InstrumentKey>) -> Self {
        Self::Account(AccountStreamEvent::Item(value))
    }
}

impl<MarketKind, ExchangeKey, AssetKey, InstrumentKey> From<MarketEvent<InstrumentKey, MarketKind>>
    for EngineEvent<MarketKind, ExchangeKey, AssetKey, InstrumentKey>
{
    fn from(value: MarketEvent<InstrumentKey, MarketKind>) -> Self {
        Self::Market(MarketStreamEvent::Item(value))
    }
}

/// Monotonically increasing event sequence. Used to track `Engine` event processing sequence.
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Sequence(pub u64);

impl Sequence {
    pub fn value(&self) -> u64 {
        self.0
    }

    pub fn fetch_add(&mut self) -> Sequence {
        let sequence = *self;
        self.0 += 1;
        sequence
    }
}

/// Test utilities.
#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test utilities: callers provide valid inputs
pub mod test_utils {
    use crate::{
        Timed, engine::state::asset::AssetState, statistic::summary::asset::TearSheetAssetGenerator,
    };
    use jiff::{SignedDuration, Timestamp};
    use rust_decimal::Decimal;
    use rustrade_execution::{
        balance::Balance,
        order::id::{OrderId, StrategyId},
        trade::{AssetFees, Trade, TradeId},
    };
    use rustrade_instrument::{
        Side, asset::QuoteAsset, instrument::name::InstrumentNameInternal, test_utils::asset,
    };

    pub fn f64_is_eq(actual: f64, expected: f64, epsilon: f64) -> bool {
        if actual.is_nan() && expected.is_nan() {
            true
        } else if actual.is_infinite() && expected.is_infinite() {
            actual.is_sign_positive() == expected.is_sign_positive()
        } else if actual.is_nan()
            || expected.is_nan()
            || actual.is_infinite()
            || expected.is_infinite()
        {
            false
        } else {
            (actual - expected).abs() < epsilon
        }
    }

    /// The instant `plus` days of 24 hours after `base`.
    pub fn time_plus_days(base: Timestamp, plus: u64) -> Timestamp {
        let hours = i64::try_from(plus).unwrap() * 24;
        base.checked_add(SignedDuration::from_hours(hours)).unwrap()
    }

    pub fn time_plus_secs(base: Timestamp, plus: i64) -> Timestamp {
        base.checked_add(SignedDuration::from_secs(plus)).unwrap()
    }

    pub fn time_plus_millis(base: Timestamp, plus: i64) -> Timestamp {
        base.checked_add(SignedDuration::from_millis(plus)).unwrap()
    }

    pub fn time_plus_micros(base: Timestamp, plus: i64) -> Timestamp {
        base.checked_add(SignedDuration::from_micros(plus)).unwrap()
    }

    pub fn trade(
        time_exchange: Timestamp,
        side: Side,
        price: f64,
        quantity: f64,
        fees: f64,
    ) -> Trade<QuoteAsset, InstrumentNameInternal> {
        Trade::new(
            TradeId::new("trade_id"),
            OrderId::new("order_id"),
            InstrumentNameInternal::new("instrument"),
            StrategyId::new("strategy"),
            time_exchange,
            side,
            price.try_into().unwrap(),
            quantity.try_into().unwrap(),
            None,
            AssetFees {
                asset: QuoteAsset,
                fees: fees.try_into().unwrap(),
                fees_quote: Some(fees.try_into().unwrap()),
            },
        )
    }

    pub fn asset_state(
        symbol: &str,
        balance_total: f64,
        balance_free: f64,
        time_exchange: Timestamp,
    ) -> AssetState {
        let balance = Timed::new(
            Balance::new(
                Decimal::try_from(balance_total).unwrap(),
                Decimal::try_from(balance_free).unwrap(),
            ),
            time_exchange,
        );

        AssetState {
            asset: asset(symbol),
            balance: Some(balance),
            // As a balance snapshot at `time_exchange` leaves it: that states the debt too.
            debt_time: Some(time_exchange),
            statistics: TearSheetAssetGenerator::init(&balance),
        }
    }
}
