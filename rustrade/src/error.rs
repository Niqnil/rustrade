use crate::{
    engine::{in_flight::InFlightDeadlineError, state::builder::EngineStateBuildError},
    execution::{
        error::ExecutionError,
        sim::{SimStartError, SimStepError, VenueFeedError},
    },
};
use jiff::Timestamp;
use rustrade_data::error::DataError;
use rustrade_execution::exchange::mock::CorporateActionRefusal;
use rustrade_instrument::{
    exchange::ExchangeId, index::error::IndexError, instrument::name::InstrumentNameExchange,
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use thiserror::Error;

/// Every error this crate returns.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum RustradeError {
    #[error("IndexError: {0}")]
    IndexError(#[from] IndexError),

    #[error("ExecutionBuilder: {0}")]
    ExecutionBuilder(String),

    #[error("ExchangeManager dropped it's ExecutionRequest receiver")]
    ExecutionRxDropped(#[from] RxDropped),

    #[error("market data: {0}")]
    MarketData(#[from] DataError),

    #[error("execution: {0}")]
    Execution(#[from] ExecutionError),

    #[error("JoinError: {0}")]
    JoinError(String),

    /// A backtest market data source failed, or violated a
    /// [`BacktestMarketData`](crate::backtest::market_data::BacktestMarketData) caller obligation.
    ///
    /// Reaching a caller as the result of a backtest means the run was **aborted** — any statistics
    /// it would have produced would cover only the portion of the dataset that was read.
    ///
    /// # Why a `String` rather than a typed source
    /// `RustradeError` derives `Clone`, `Eq`, `Ord`, `Hash` and both serde impls, so every payload
    /// must too. The sources this reports are caller-supplied and provider-specific — the LSE
    /// integration's own error is deliberately neither `Clone` nor `PartialEq`, matching every
    /// REST-backed integration in `rustrade-data` — so no typed variant could hold one. A source
    /// whose failure *is* a [`DataError`] should surface as [`MarketData`](Self::MarketData), which
    /// keeps the cause; this variant is for everything else, plus this crate's own obligation
    /// diagnostics.
    ///
    /// # Appended deliberately
    /// New variants belong at the end. `RustradeError` derives `Ord`/`PartialOrd` from declaration
    /// order and `Serialize`/`Deserialize`, so inserting mid-enum reorders every comparison and
    /// shifts the variant index any index-based serializer writes.
    #[error("backtest market data: {0}")]
    BacktestMarketData(String),

    /// Every open request the strategy sent was rejected, so the session filled nothing.
    ///
    /// The statistics such a run produces are a tear sheet of zeros, indistinguishable at a
    /// glance from a strategy that deliberately stayed flat. That is a failed run rather than a
    /// result, so it is reported as an error instead of being returned as one.
    ///
    /// A strategy that sends no requests at all is unaffected.
    #[error(
        "backtest filled nothing: all {rejected} open requests were rejected (first reason: {reason})"
    )]
    BacktestAllOrdersRejected { rejected: usize, reason: String },

    /// A simulated run delivered `limit` account events without once drawing on its source or
    /// reaching a venue deadline, so the strategy is trading on its own fills faster than the
    /// source supplies events.
    ///
    /// # What this diagnoses
    /// The budget counts account events between source events, so it reports two kinds of cycle:
    ///
    /// - **Zero-delay.** A strategy that opens an order in response to its own fill, against a
    ///   venue whose simulated round trip is zero, has each response stamped at the very instant of
    ///   the request that provoked it. It outranks every later source event, the simulated clock
    ///   never advances, and the market source is never drawn again. No discrete-event simulator
    ///   can resolve such a cycle by scheduling alone: there is no instant at which to place the
    ///   response that is both "after its cause" and "before the next input". The round trip is
    ///   zero when both legs of the venue's
    ///   [`latency`](rustrade_execution::client::mock::MockExecutionConfig::latency) are zero.
    /// - **Running ahead of the source.** At a non-zero round trip simulated time does advance from
    ///   fill to fill, but the run is still abandoned once `limit` account events fall before the
    ///   next source event. A strategy that answers each fill with more than one order multiplies
    ///   the orders in flight with every round trip, and one that trades on its own fills through a
    ///   long gap in the data keeps going until the gap ends.
    ///
    /// The asynchronous execution path does not report this. It masks the cycle by racing: an
    /// unpaced market stream on another task runs ahead of the engine, so the strategy's own fills
    /// arrive interleaved with input rather than ahead of it. That is the non-determinism
    /// [`SimRunner`] exists to remove, which is why removing it makes this configuration visible.
    ///
    /// # Fixing it
    /// Stop the strategy generating orders in response to its own account events. A non-zero
    /// round trip (either latency leg above zero) ends only the zero-delay kind. Raising
    /// [`SimRunner::with_feedback_limit`] is right only when the burst is genuine, such as a tick
    /// crossing thousands of resting orders at once; for a zero-delay cycle it only delays the
    /// report, as no limit ends one.
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    ///
    /// [`SimRunner`]: crate::execution::sim::SimRunner
    /// [`SimRunner::with_feedback_limit`]: crate::execution::sim::SimRunner::with_feedback_limit
    #[error(
        "simulated feedback loop on {exchange} at {time}: {limit} account events were delivered \
         with no source event, venue feed event or venue deadline in between. Usually the strategy is trading on its \
         own fills faster than the source supplies events: stop generating orders from its own \
         account events (a venue latency of zero both ways is a zero round trip, which no limit \
         ends). \
         If one tick genuinely filled that many resting orders, raise the limit"
    )]
    SimFeedbackLoop {
        exchange: ExchangeId,
        time: Timestamp,
        limit: usize,
    },

    /// The data given for the engine's starting state was invalid, such as a position seed, a
    /// balance for an asset the instruments do not include, or expiry handling for an exchange
    /// none of them trades on — see [`EngineStateBuildError`].
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    #[error("engine state build: {0}")]
    EngineStateBuild(#[from] EngineStateBuildError),

    /// An in-flight deadline override was invalid — see [`InFlightDeadlineError`].
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    #[error("in-flight deadline: {0}")]
    InFlightDeadline(#[from] InFlightDeadlineError),
    /// A [`SimStart`](crate::execution::sim::SimStart) could not be applied to a simulated venue
    /// — see [`SimStartError`].
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    #[error("simulation start: {0}")]
    SimStart(#[from] SimStartError),
    /// A [`SimStepper`](crate::execution::sim::SimStepper) could not take a step — see
    /// [`SimStepError`].
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    #[error("simulation step: {0}")]
    SimStep(#[from] SimStepError),
    /// A simulation could not use its venue feed — see [`VenueFeedError`].
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    #[error("venue feed: {0}")]
    VenueFeed(#[from] VenueFeedError),
    /// A simulated venue refused a corporate action that the engine would have applied, such as a
    /// split it cannot settle, or would have undone a split that the engine will not. The run ended
    /// before the engine was shown the action.
    ///
    /// Applied by the engine alone, a split leaves the two on different share scales, and every
    /// holding, order and price after it is wrong on one side. So there is no result. The `refusal`
    /// says what to change: often, close the options on the equity or cancel the order that holds
    /// it before the split.
    ///
    /// # Appended deliberately
    /// See [`BacktestMarketData`](Self::BacktestMarketData) — new variants belong at the end.
    #[error(
        "simulated venue {exchange} and the engine would not both apply corporate action {id} on \
         {instrument} at {time}: {refusal}"
    )]
    CorporateActionRefused {
        exchange: ExchangeId,
        instrument: InstrumentNameExchange,
        id: SmolStr,
        time: Timestamp,
        refusal: CorporateActionRefusal,
    },
}
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
#[error("RxDropped")]
pub struct RxDropped;

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for RxDropped {
    fn from(_: tokio::sync::mpsc::error::SendError<T>) -> Self {
        Self
    }
}

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for RustradeError {
    fn from(_: tokio::sync::mpsc::error::SendError<T>) -> Self {
        Self::ExecutionRxDropped(RxDropped)
    }
}

impl From<tokio::task::JoinError> for RustradeError {
    fn from(value: tokio::task::JoinError) -> Self {
        Self::JoinError(format!("{value:?}"))
    }
}
