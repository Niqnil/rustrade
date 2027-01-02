//! Drives a simulation from outside, one instant at a time.

use super::{
    CLASS_VENUE, DEFAULT_FEEDBACK_LIMIT, RequestDrain, RouteFault, SimCore, SimFault, SimVenue,
    Step, VenueMarketUpdate, source_class,
};
use crate::{
    EngineEvent,
    engine::{
        Engine, Processor,
        clock::{EngineClock, HistoricalClock},
        execution_tx::MultiExchangeTxMap,
        state::{EngineState, position::PositionSeed},
    },
    error::RustradeError,
    shutdown::Shutdown,
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::{event::MarketEvent, streams::consumer::MarketStreamEvent};
use rustrade_instrument::{
    Side,
    exchange::ExchangeIndex,
    instrument::{InstrumentIndex, name::InstrumentNameInternal},
};
use rustrade_integration::{Terminal, collection::FnvIndexMap};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, fmt::Debug};
use thiserror::Error;

/// The [`Engine`] a [`SimStepper`] drives: a simulated clock, and execution requests routed to the
/// simulated venues by the [`MultiExchangeTxMap`] a [`SimExecutionBuild`] returns.
///
/// [`SimExecutionBuild`]: super::SimExecutionBuild
pub type SimEngine<GlobalData, InstrumentData, Strategy, Risk> = Engine<
    HistoricalClock,
    EngineState<GlobalData, InstrumentData>,
    MultiExchangeTxMap,
    Strategy,
    Risk,
>;

/// What processing one event produced, as [`SimStepper`]'s calls return it: the `Engine`'s own
/// audit of that event.
pub type StepAudit<GlobalData, InstrumentData, Strategy, Risk, MarketKind> = <SimEngine<
    GlobalData,
    InstrumentData,
    Strategy,
    Risk,
> as Processor<
    EngineEvent<MarketKind>,
>>::Audit;

/// Deterministic, synchronous driver for simulated venues, advanced by its caller one instant at
/// a time: the gym-style loop of feeding a bar, observing, acting, and feeding the next.
///
/// It drives the same venues, in the same order, as [`SimRunner`](super::SimRunner) does for a
/// backtest, and books every fill through the same `Engine` path, so a policy trained against it
/// trades through the code it will run on. What differs is who decides when an instant is
/// complete. A `SimRunner` reads a `Stream` and cannot tell "nothing more yet" from "nothing more
/// at this instant", so it waits. A `SimStepper` is handed every event of one instant at once, so
/// it knows, and settles everything due at that instant before it returns.
///
/// Every call is synchronous and spawns nothing: there is no runtime to await and no task to
/// join, so it can run inside `tokio::task::spawn_blocking`, or on any thread. A `SimStepper` holds
/// no global or thread-local state, and is `Send`, so many can live side by side in one process.
///
/// # Building one
/// 1. Build the venues with a [`SimExecutionBuilder`](super::SimExecutionBuilder), from a
///    [`SimStart`](super::SimStart) when the account opens holding positions.
/// 2. Build the `Engine` with a [`HistoricalClock`], the build's
///    [`execution_tx_map`](super::SimExecutionBuild::execution_tx_map), and the build's
///    [`position_seeds`](super::SimExecutionBuild::position_seeds).
/// 3. Build the stepper with [`SimStepper::new`], from the build's
///    [`venues`](super::SimExecutionBuild::venues) and a clone of the same clock.
///
/// The repository's `sim_stepper` example does exactly this.
///
/// # One step
/// [`step`](Self::step) takes an instant and every event at it, then:
/// 1. Books every request the `Engine` sent since the previous call, at the instant it was sent.
///    An order sent after the previous step is therefore filled against the previous instant's
///    market, not this one's.
/// 2. Delivers everything that came due between the two instants, in time order: delayed fills,
///    and the venues' own deadlines (order expiries, holding costs).
/// 3. Hands the instant's market data to the venues, which match resting orders against it, and
///    shows each event to the `Engine`. Auxiliary events at the instant go first, then market data.
///    A bar that fills a market order held for it is shown after that fill, as on
///    [`SimRunner`](super::SimRunner): see `A bar that fills a held market order` in its
///    `# Ordering contract`.
/// 4. Delivers every fill, rejection and balance update due at the instant, including those for
///    orders the `Engine`'s strategy sent in reply to this instant's events.
///
/// When it returns, the `Engine`'s state holds everything due at the instant: positions,
/// balances, and order states. It returns the `Engine`'s audit of each event it showed it, in
/// order: a fill arrives as an [`AccountEventKind::Trade`], and a refused order as an
/// [`AccountEventKind::OrderSnapshot`] in a rejected state, keyed by its instrument and
/// `ClientOrderId`, so every request is answered in the same call.
///
/// An instant may carry events for only some instruments.
///
/// # Matching orders against finer data than the steps
/// [`step_with_venue_events`](Self::step_with_venue_events) also takes market data for the venues
/// alone, from after the previous step up to this one: one-second bars or trades between two hourly
/// steps, say. The venues match resting orders against each at its own instant, and the `Engine` is
/// shown what that filled but never the data. See `# A venue feed` on
/// [`SimRunner`](super::SimRunner), which this follows.
///
/// A caller still acts only at a step's instant. Only the `Engine`'s own strategy can reply to a
/// fill inside one, and its orders then meet the venue events after it.
///
/// # Acting between steps
/// Orders the caller decides after observing a step go through the `Engine`, for example with
/// [`Engine::action`] and a [`Command::SendOpenRequests`](crate::engine::command::Command), which
/// sends them synchronously and needs no strategy. Then either:
/// - call [`settle`](Self::settle), which books them at the current instant and returns once they
///   and everything they caused are delivered. It can be called any number of times at one
///   instant, each call seeing what the previous ones booked, so a later order can be sized from
///   the balances an earlier one left; or
/// - call the next [`step`](Self::step), which books them first, at the instant they were sent.
///
/// # Fill timing is an optimistic idealisation
/// At zero latency an order sent after the instant `T` fills against the market as of `T`: a
/// market order at the price of the bar just delivered, typically its close. That assumes trading
/// at exactly the observed price, with no time to react, no spread crossed and no market impact.
/// A policy can learn to exploit it. Slippage
/// ([`MockExecutionConfig::slippage`](rustrade_execution::client::mock::MockExecutionConfig))
/// raises the cost of trading, but does not remove the information advantage.
///
/// [`MockExecutionConfig::market_order_timing`] removes it. Under
/// [`MarketOrderTiming::NextBar`] a market order sent after the instant `T` is held, and a
/// [`settle`](Self::settle) returns with it open. The next step whose bar is for that instrument
/// fills it at that bar's open (or its close, for an order that arrived more than a grace period
/// after the bar began: see [`NextBarPrice::Open`]), or at its worst price as a stress bound, and shows the `Engine` the
/// fill before the bar. An order still held at [`finish`](Self::finish) is answered as expired.
///
/// [`MockExecutionConfig::market_order_timing`]: rustrade_execution::client::mock::MockExecutionConfig::market_order_timing
/// [`MarketOrderTiming::NextBar`]: rustrade_execution::fill::MarketOrderTiming::NextBar
/// [`NextBarPrice::Open`]: rustrade_execution::fill::NextBarPrice::Open
///
/// # Latency
/// With a non-zero [`latency`](rustrade_execution::client::mock::MockExecutionConfig::latency), a
/// request reaches its venue `to_venue` after it was sent, and its result reaches the `Engine`
/// `from_venue` later, as on [`SimRunner`](super::SimRunner). A step or settle only runs what is
/// due by its instant, so a delayed fill lands in the first step whose instant reaches it, before
/// that step's market data.
///
/// # A market order on an instrument with no event at this instant
/// A venue keeps each instrument's last market. By default, a market order on an instrument with
/// no event at the current instant is therefore filled at that instrument's last price, however
/// old, and one on an instrument that has never had a market is rejected. A real order would
/// instead trade against the book as it is now, or be refused if the market is closed. A halt the
/// feed reports is modelled: see
/// [`MockExecutionConfig::halt_policy`](rustrade_execution::client::mock::MockExecutionConfig::halt_policy).
///
/// [`MockExecutionConfig::stale_market`] closes that gap on a bar feed. Under
/// [`StaleMarketPolicy::Wait`] an order on an instrument last observed fresh longer ago than its
/// `max_age` is held, a limit order as well as a market one, and a [`settle`](Self::settle)
/// returns with it open. The next step with a fresh observation of that instrument fills it at
/// the market that observation leaves, a limit order capped at its limit and resting what that
/// market does not fill, and shows the `Engine` the fill after it. An immediate-or-cancel order is
/// rejected instead.
/// Without the policy, the gap is the caller's to avoid, for example by sending orders only for
/// instruments that had an event at this instant.
///
/// [`MockExecutionConfig::stale_market`]: rustrade_execution::client::mock::MockExecutionConfig::stale_market
/// [`StaleMarketPolicy::Wait`]: rustrade_execution::fill::StaleMarketPolicy::Wait
///
/// [`AccountEventKind::Trade`]: rustrade_execution::AccountEventKind::Trade
/// [`AccountEventKind::OrderSnapshot`]: rustrade_execution::AccountEventKind::OrderSnapshot
///
/// # Bar timestamps
/// A bar's price is known only once it closes, so a candle must be stamped at its close:
/// `MarketEvent::time_exchange` is the candle's `close_time`, and the step's instant.
///
/// # Errors end the session
/// Every call returns an `Err` rather than panicking, including for a misconfiguration that
/// [`SimRunner`](super::SimRunner) panics on. After any `Err`, every later call returns the same
/// error: a partly applied step leaves no state worth continuing from.
///
/// # Ending
/// [`finish`](Self::finish) ends the session as a backtest ends: the `Engine` stops generating
/// orders, and everything still scheduled is delivered. A deadline after the last instant is
/// never reached. Dropping a stepper without finishing it is also fine: nothing was spawned, so
/// nothing is left running.
///
/// Shutting the `Engine` down instead, with [`SyncShutdown::shutdown`], abandons everything still
/// scheduled, as it does for a backtest, and the call that observes it fails with
/// [`SimStepError::Finished`].
///
/// [`SyncShutdown::shutdown`]: crate::shutdown::SyncShutdown::shutdown
pub struct SimStepper<MarketKind>
where
    MarketKind: VenueMarketUpdate,
{
    core: SimCore<MarketKind>,
    /// The clock's instant when this stepper was built, which the first step may not precede.
    session_start: Timestamp,
    /// The instant of the most recent step.
    instant: Option<Timestamp>,
    /// Whether the `Engine` passed to the first call has been checked against this stepper.
    checked: bool,
    ended: Option<Ended>,
}

/// Manual because a derive would demand `MarketKind: Debug`, as on `SimCore`.
impl<MarketKind> std::fmt::Debug for SimStepper<MarketKind>
where
    MarketKind: VenueMarketUpdate,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimStepper")
            .field("core", &self.core)
            .field("session_start", &self.session_start)
            .field("instant", &self.instant)
            .field("checked", &self.checked)
            .field("ended", &self.ended)
            .finish()
    }
}

/// Why a [`SimStepper`] takes no further steps.
#[derive(Debug)]
enum Ended {
    /// [`SimStepper::finish`] ran.
    Finished,
    /// A call failed with this error, which every later call returns.
    Failed(RustradeError),
}

/// Why a [`SimStepper`] call failed. After any of them the stepper takes no further steps.
///
/// `#[non_exhaustive]`: a later check adds a variant without a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Error)]
#[non_exhaustive]
pub enum SimStepError {
    /// A step's instant is not after the previous step's, or is before the session start.
    #[error("a step at {time} is not after the previous instant {previous}")]
    NotLater {
        time: Timestamp,
        previous: Timestamp,
    },
    /// An event passed to a step is stamped at another instant.
    #[error("an event stamped {found} was passed to the step at {time}")]
    OffInstant { time: Timestamp, found: Timestamp },
    /// A venue event passed to a step is not after the previous step's instant, or is after the
    /// step's own. On the first step, it is before the session start.
    #[error("a venue event stamped {found} was passed to the step from {previous} to {time}")]
    VenueEventOffStep {
        time: Timestamp,
        previous: Timestamp,
        found: Timestamp,
    },
    /// The simulation is misconfigured in a way that would otherwise drop or misplace an event,
    /// such as a key absent from a venue's own index.
    #[error("{0}")]
    Misconfigured(String),
    /// The `Engine` was not built for this stepper: its clock is not the stepper's.
    #[error("the Engine was not built with this SimStepper's clock")]
    WrongEngine,
    /// The `Engine`'s positions on the venues' instruments differ from the
    /// [`SimStart`](super::SimStart) the venues were built from.
    #[error("the Engine's starting positions differ from the venues' SimStart: {0}")]
    StartMismatch(String),
    /// The `Engine` reported a terminal audit, such as an unrecoverable error, and stopped.
    #[error("the Engine stopped: {0}")]
    EngineStopped(String),
    /// The session already ended with [`SimStepper::finish`], or the `Engine` was shut down,
    /// abandoning everything still scheduled.
    #[error("the simulation has finished")]
    Finished,
}

/// How far a call runs the queue once its own events are delivered.
#[derive(Debug, Clone, Copy)]
enum Until {
    /// Up to and including this instant.
    Instant(Timestamp),
    /// Until nothing is left.
    Drained,
}

impl<MarketKind> SimStepper<MarketKind>
where
    MarketKind: VenueMarketUpdate,
{
    /// Construct a `SimStepper` over the provided venues.
    ///
    /// `clock` must be a clone of the [`HistoricalClock`] the `Engine` was built with; the first
    /// call checks it. Its instant now is the session start: the venues' opening balances are
    /// stamped at it, and no step may precede it.
    ///
    /// # Errors
    /// [`SimStepError::Misconfigured`] if a venue's opening account references an asset or
    /// instrument absent from that venue's own index, or if its
    /// [`MarketHistory`](super::MarketHistory) has a bar that ended after `clock`'s instant, or a
    /// trade at it or later.
    pub fn new(
        venues: FnvIndexMap<ExchangeIndex, SimVenue>,
        clock: HistoricalClock,
    ) -> Result<Self, RustradeError> {
        let session_start = clock.time();
        let core = SimCore::new(venues, clock, DEFAULT_FEEDBACK_LIMIT).map_err(misconfigured)?;

        Ok(Self {
            core,
            session_start,
            instant: None,
            checked: false,
            ended: None,
        })
    }

    /// Set how many account events one call may deliver with no market event or venue deadline in
    /// between before it fails with [`RustradeError::SimFeedbackLoop`]. Each call starts afresh.
    /// Defaults to [`DEFAULT_FEEDBACK_LIMIT`]; see [`SimRunner::with_feedback_limit`].
    ///
    /// [`SimRunner::with_feedback_limit`]: super::SimRunner::with_feedback_limit
    #[must_use]
    pub fn with_feedback_limit(mut self, limit: usize) -> Self {
        self.core.feedback_limit = limit;
        self
    }

    /// The venues this stepper drives.
    pub fn venues(&self) -> &FnvIndexMap<ExchangeIndex, SimVenue> {
        &self.core.venues
    }

    /// The instant of the most recent step, or `None` before the first.
    pub fn instant(&self) -> Option<Timestamp> {
        self.instant
    }

    /// Whether this stepper takes no further steps: it finished, or a call failed.
    pub fn has_ended(&self) -> bool {
        self.ended.is_some()
    }

    /// Advance to `time`, showing the `Engine` every event in `events`, all at that instant, and
    /// return once everything due by it is delivered. See the type's `# One step`.
    ///
    /// `events` may be empty, which moves simulated time to `time` and delivers what came due.
    ///
    /// # Errors
    /// - [`SimStepError::NotLater`] if `time` is not after the previous step's instant, or is
    ///   before the session start.
    /// - [`SimStepError::OffInstant`] if a market event's `time_exchange`, or a corporate
    ///   action's `effective_time`, is not `time`.
    /// - Those of every call: see [`settle`](Self::settle).
    pub fn step<GlobalData, InstrumentData, Strategy, Risk>(
        &mut self,
        engine: &mut SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
        time: Timestamp,
        events: impl IntoIterator<Item = EngineEvent<MarketKind>>,
    ) -> Result<Vec<StepAudit<GlobalData, InstrumentData, Strategy, Risk, MarketKind>>, RustradeError>
    where
        SimEngine<GlobalData, InstrumentData, Strategy, Risk>:
            Processor<EngineEvent<MarketKind>, Audit: Terminal + Debug>,
    {
        self.step_with_venue_events(engine, time, events, std::iter::empty())
    }

    /// [`step`](Self::step), with market data for the venues alone in `venue_events`, which the
    /// `Engine` is never shown. See the type's
    /// `# Matching orders against finer data than the steps`.
    ///
    /// `venue_events` must be ascending by `time_exchange`, after the previous step's instant and
    /// no later than `time`. On the first step they may start at the session start.
    ///
    /// # Errors
    /// Those of [`step`](Self::step), and:
    /// - [`SimStepError::VenueEventOffStep`] if a venue event is outside that range;
    /// - [`RustradeError::VenueFeed`] if venue events are not ascending, or if a bar in `events`
    ///   has no period, on an instrument that has had venue events. [`finish`](Self::finish)
    ///   returns it too, if venue events were given and none reached a venue.
    pub fn step_with_venue_events<GlobalData, InstrumentData, Strategy, Risk>(
        &mut self,
        engine: &mut SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
        time: Timestamp,
        events: impl IntoIterator<Item = EngineEvent<MarketKind>>,
        venue_events: impl IntoIterator<Item = MarketEvent<InstrumentIndex, MarketKind>>,
    ) -> Result<Vec<StepAudit<GlobalData, InstrumentData, Strategy, Risk, MarketKind>>, RustradeError>
    where
        SimEngine<GlobalData, InstrumentData, Strategy, Risk>:
            Processor<EngineEvent<MarketKind>, Audit: Terminal + Debug>,
    {
        self.guarded(|this| {
            this.check_engine(engine)?;
            this.core.since_source = 0;

            let previous = this.instant.unwrap_or(this.session_start);
            if time < previous || this.instant.is_some_and(|previous| time == previous) {
                return Err(SimStepError::NotLater { time, previous }.into());
            }

            let mut batch = events.into_iter().collect::<Vec<_>>();
            if let Some(found) = batch.iter().filter_map(stamp).find(|found| *found != time) {
                return Err(SimStepError::OffInstant { time, found }.into());
            }
            // Stable, so events of one class keep the caller's order.
            batch.sort_by_key(source_class);

            let mut venue_events = venue_events.into_iter().collect::<VecDeque<_>>();
            if let Some(found) =
                venue_events
                    .iter()
                    .map(|event| event.time_exchange)
                    .find(|found| {
                        *found > time
                            || *found < previous
                            || (this.instant.is_some() && *found == previous)
                    })
            {
                return Err(SimStepError::VenueEventOffStep {
                    time,
                    previous,
                    found,
                }
                .into());
            }
            this.core.venue_feed.step(
                time,
                this.instant.is_none(),
                !batch.is_empty(),
                !venue_events.is_empty(),
            );

            let mut audits = Vec::with_capacity(batch.len());
            this.run(
                engine,
                &mut VecDeque::from(batch),
                &mut venue_events,
                Until::Instant(time),
                &mut audits,
            )?;

            // An instant with no market data has nothing that would move the clock, and the next
            // settle books at the clock's instant.
            engine.clock.advance_to(time);
            this.instant = Some(time);

            Ok(audits)
        })
    }

    /// Book every request the `Engine` sent since the previous call, at the current instant, and
    /// return once everything due by that instant is delivered. See the type's
    /// `# Acting between steps`.
    ///
    /// A request a non-zero latency delays past the current instant is booked by the step that
    /// reaches its arrival instead.
    ///
    /// # Errors
    /// Any of these ends the session:
    /// - [`SimStepError::WrongEngine`] if `engine` was not built with this stepper's clock, and
    ///   [`SimStepError::StartMismatch`] if its positions on the venues' instruments differ from
    ///   the venues' [`SimStart`](super::SimStart). Both are checked on the first call only.
    /// - [`RustradeError::CorporateActionRefused`] if a venue refuses a corporate action the
    ///   `Engine` would have applied: see [`SimRunner`](super::SimRunner).
    /// - [`RustradeError::SimFeedbackLoop`] if the `Engine` keeps trading on its own fills faster
    ///   than the source supplies events — see [`with_feedback_limit`](Self::with_feedback_limit).
    /// - [`SimStepError::EngineStopped`] if the `Engine` reports a terminal audit.
    /// - [`SimStepError::Misconfigured`] if a venue produces an event its index cannot translate,
    ///   or a simulated instant overflows.
    /// - [`SimStepError::Finished`] after [`finish`](Self::finish), or once the `Engine` has been
    ///   shut down, and the original error after any failed call.
    pub fn settle<GlobalData, InstrumentData, Strategy, Risk>(
        &mut self,
        engine: &mut SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
    ) -> Result<Vec<StepAudit<GlobalData, InstrumentData, Strategy, Risk, MarketKind>>, RustradeError>
    where
        SimEngine<GlobalData, InstrumentData, Strategy, Risk>:
            Processor<EngineEvent<MarketKind>, Audit: Terminal + Debug>,
    {
        self.guarded(|this| {
            this.check_engine(engine)?;
            // The caller acting is not the Engine trading on its own fills, so each call starts a
            // fresh feedback budget.
            this.core.since_source = 0;

            let mut audits = Vec::new();
            this.run(
                engine,
                &mut VecDeque::new(),
                &mut VecDeque::new(),
                Until::Instant(engine.clock.time()),
                &mut audits,
            )?;

            Ok(audits)
        })
    }

    /// End the session as a backtest ends, and return what that delivered.
    ///
    /// The `Engine` is shown [`Shutdown::AfterDrain`], so it stops generating orders, and then
    /// everything still scheduled is delivered: delayed fills, and responses to requests already
    /// sent. A venue deadline after the last instant is never reached.
    ///
    /// # Errors
    /// Those of [`settle`](Self::settle), and [`RustradeError::VenueFeed`] if venue events were
    /// given and none reached a venue.
    pub fn finish<GlobalData, InstrumentData, Strategy, Risk>(
        &mut self,
        engine: &mut SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
    ) -> Result<Vec<StepAudit<GlobalData, InstrumentData, Strategy, Risk, MarketKind>>, RustradeError>
    where
        SimEngine<GlobalData, InstrumentData, Strategy, Risk>:
            Processor<EngineEvent<MarketKind>, Audit: Terminal + Debug>,
    {
        self.guarded(|this| {
            this.check_engine(engine)?;

            if let Some(error) = this.core.venue_feed.unused() {
                return Err(error.into());
            }

            // As on source exhaustion in `SimRunner`: no deadline past the last instant, and a
            // fresh feedback budget for the drain.
            this.core.wakeups.stop();
            this.core.since_source = 0;

            let mut audits = Vec::new();
            process(
                engine,
                EngineEvent::Shutdown(Shutdown::AfterDrain),
                &mut audits,
            )?;
            this.run(
                engine,
                &mut VecDeque::new(),
                &mut VecDeque::new(),
                Until::Drained,
                &mut audits,
            )?;

            this.ended = Some(Ended::Finished);
            Ok(audits)
        })
    }

    /// Run `call` unless the session has ended, and end it if `call` fails.
    fn guarded<T>(
        &mut self,
        call: impl FnOnce(&mut Self) -> Result<T, RustradeError>,
    ) -> Result<T, RustradeError> {
        match &self.ended {
            Some(Ended::Finished) => return Err(SimStepError::Finished.into()),
            Some(Ended::Failed(error)) => return Err(error.clone()),
            None => {}
        }

        let result = call(self);
        if let Err(error) = &result {
            self.ended = Some(Ended::Failed(error.clone()));
        }
        result
    }

    /// On the first call only: check that `engine` was built for this stepper.
    fn check_engine<GlobalData, InstrumentData, Strategy, Risk>(
        &mut self,
        engine: &SimEngine<GlobalData, InstrumentData, Strategy, Risk>,
    ) -> Result<(), SimStepError> {
        if self.checked {
            return Ok(());
        }

        if !engine.clock.is_shared_with(&self.core.clock) {
            return Err(SimStepError::WrongEngine);
        }
        check_start(&self.core.venues, &engine.state)?;

        self.checked = true;
        Ok(())
    }

    /// Deliver `batch` and `venue_events`, merged with the queue on `(time, class)` as
    /// [`SimRunner`](super::SimRunner) merges its source and venue feed, then whatever else is due
    /// by `until`.
    fn run<Processed>(
        &mut self,
        engine: &mut Processed,
        batch: &mut VecDeque<EngineEvent<MarketKind>>,
        venue_events: &mut VecDeque<MarketEvent<InstrumentIndex, MarketKind>>,
        until: Until,
        audits: &mut Vec<Processed::Audit>,
    ) -> Result<(), RustradeError>
    where
        Processed: Processor<EngineEvent<MarketKind>, Audit: Terminal + Debug>,
    {
        loop {
            // Venues are seeded before anything else, so the Engine starts from a known account.
            if let Some(event) = self.core.seeding.pop_front() {
                process(engine, event, audits)?;
                continue;
            }

            // Everything the Engine sent while processing the previous event is already queued
            // (its requests are sent synchronously inside `process`), so this observes it in full.
            // Sent by `SyncShutdown::shutdown`, between calls or from a strategy hook within one.
            // Either way the session is over, and an `Ok` would claim this call's events delivered.
            if self.core.drain_requests().map_err(misconfigured)? == RequestDrain::Abandon {
                self.core.abandon();
                return Err(SimStepError::Finished.into());
            }

            // A bar held back behind the fill it released, once that fill is out: it came before
            // the rest of the batch.
            if let Some(event) = self.core.take_deferred() {
                process(engine, event, audits)?;
                continue;
            }

            // The venue event ahead of the rest of the batch, if one is.
            let feed_ordering = venue_events
                .front()
                .map(|event| (event.time_exchange, CLASS_VENUE));
            let (queue_leads, feed_leads) = match (batch.front(), until) {
                // Not yet due, so what is due before it is in the queue.
                _ if self.core.has_deferred() => (true, false),
                (event, Until::Instant(time)) => {
                    let ordering = event.map(|event| (time, source_class(event)));
                    match (feed_ordering, ordering) {
                        (Some(feed), ordering) if ordering.is_none_or(|event| feed < event) => {
                            (self.core.leads(feed), true)
                        }
                        (_, Some(event)) => (self.core.leads(event), false),
                        (_, None) => (self.core.due_by(time), false),
                    }
                }
                // Until the queue pops empty, which ends the run below.
                (_, Until::Drained) => (true, false),
            };

            if queue_leads {
                // Checked before popping, so the diagnostic can name the event that would have been
                // emitted rather than one already gone.
                if let Some(error) = self.core.check_feedback() {
                    return Err(error);
                }

                match self.core.pop().map_err(misconfigured)? {
                    Step::Emitted(event) => process(engine, event, audits)?,
                    Step::Acted | Step::Woken => {}
                    // Drained, once every market order still held for a bar that will never
                    // come is answered.
                    Step::Empty => {
                        if matches!(until, Until::Drained)
                            && self.core.expire_held().map_err(misconfigured)?
                        {
                            continue;
                        }
                        return Ok(());
                    }
                }
                continue;
            }

            if feed_leads && let Some(event) = venue_events.pop_front() {
                self.core.venue_feed.advance(event.time_exchange)?;
                self.core.route_venue_event(&event).map_err(misconfigured)?;
                continue;
            }

            // A drain carries no batch: the queue leads it until it pops empty, above.
            let (Some(event), Until::Instant(time)) = (batch.pop_front(), until) else {
                return Ok(());
            };

            self.core.judge_against_venue_feed(&event)?;

            // Routed before the Engine sees the event, so an order it sends in reply is matched
            // against the market as of this instant. A bar that released a held market order is
            // held back instead, and shown once its fill is out.
            if let Some(event) = self.core.route_source(time, event).map_err(unroutable)? {
                process(engine, event, audits)?;
            }
        }
    }
}

/// Show `event` to the `Engine` and keep its audit, failing if the audit is terminal.
fn process<Processed, MarketKind>(
    engine: &mut Processed,
    event: EngineEvent<MarketKind>,
    audits: &mut Vec<Processed::Audit>,
) -> Result<(), RustradeError>
where
    Processed: Processor<EngineEvent<MarketKind>, Audit: Terminal + Debug>,
{
    let audit = engine.process(event);
    if audit.is_terminal() {
        return Err(SimStepError::EngineStopped(format!("{audit:?}")).into());
    }

    audits.push(audit);
    Ok(())
}

/// The instant an event states it belongs to, for the events that state one.
fn stamp<MarketKind>(event: &EngineEvent<MarketKind>) -> Option<Timestamp> {
    match event {
        EngineEvent::Market(MarketStreamEvent::Item(event)) => Some(event.time_exchange),
        EngineEvent::CorporateAction { effective_time, .. } => Some(*effective_time),
        _ => None,
    }
}

/// Check the `Engine`'s positions on each venue built from a [`SimStart`](super::SimStart) against
/// the positions that start seeded.
///
/// Compared on instrument, side, quantity and entry price: what the venue's ledger and the
/// `Engine`'s position both depend on.
fn check_start<GlobalData, InstrumentData>(
    venues: &FnvIndexMap<ExchangeIndex, SimVenue>,
    state: &EngineState<GlobalData, InstrumentData>,
) -> Result<(), SimStepError> {
    type Held = (InstrumentNameInternal, Side, Decimal, Decimal);

    let started = venues
        .iter()
        .filter_map(|(exchange, slot)| Some((*exchange, slot.position_seeds.as_ref()?)))
        .collect::<Vec<_>>();
    if started.is_empty() {
        return Ok(());
    }

    let mut seeded = started
        .iter()
        .flat_map(|(_, seeds)| seeds.iter())
        .map(|seed: &PositionSeed| {
            (
                seed.instrument.clone(),
                seed.side,
                seed.quantity_abs,
                seed.price_entry_average,
            )
        })
        .collect::<Vec<Held>>();

    let mut held = state
        .instruments
        .0
        .values()
        .filter(|instrument| {
            started
                .iter()
                .any(|(exchange, _)| *exchange == instrument.instrument.exchange)
        })
        .flat_map(|instrument| {
            instrument.position.positions.values().map(|position| {
                (
                    instrument.instrument.name_internal.clone(),
                    position.side,
                    position.quantity_abs,
                    position.price_entry_average,
                )
            })
        })
        .collect::<Vec<Held>>();

    seeded.sort();
    held.sort();

    if seeded == held {
        Ok(())
    } else {
        Err(SimStepError::StartMismatch(format!(
            "the Engine holds {held:?}, but the venues were started with {seeded:?}"
        )))
    }
}

/// How a [`SimStepper`] reports a [`SimFault`], which [`SimRunner`](super::SimRunner) panics on.
fn misconfigured(reason: SimFault) -> RustradeError {
    SimStepError::Misconfigured(format!("SimStepper {reason}")).into()
}

/// How [`SimStepper`] reports a [`RouteFault`].
fn unroutable(fault: RouteFault) -> RustradeError {
    match fault {
        RouteFault::Misconfigured(reason) => misconfigured(reason),
        RouteFault::Diverged(error) => error,
    }
}

/// A `SimStepper` and the `Engine` it drives can be held in a map and moved between threads.
const _: () = {
    const fn assert_send<T: Send + 'static>() {}

    assert_send::<SimStepper<rustrade_data::event::DataKind>>();
    assert_send::<
        SimEngine<
            crate::engine::state::global::DefaultGlobalData,
            crate::engine::state::instrument::data::DefaultInstrumentMarketData,
            crate::strategy::DefaultStrategy<
                EngineState<
                    crate::engine::state::global::DefaultGlobalData,
                    crate::engine::state::instrument::data::DefaultInstrumentMarketData,
                >,
            >,
            crate::risk::DefaultRiskManager<
                EngineState<
                    crate::engine::state::global::DefaultGlobalData,
                    crate::engine::state::instrument::data::DefaultInstrumentMarketData,
                >,
            >,
        >,
    >();
};
