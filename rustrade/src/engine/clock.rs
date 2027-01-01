use crate::{EngineEvent, engine::Processor, execution::AccountStreamEvent};
use jiff::{SignedDuration, Timestamp};
use rustrade_data::streams::consumer::MarketStreamEvent;
use rustrade_execution::AccountEventKind;
use seqlock::{RawInstant, SeqLockInstant};
use serde::{Deserialize, Serialize};
use std::{
    fmt::Debug,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tracing::{debug, error, warn};

mod seqlock;

/// The atomics [`seqlock`] is built from: the standard library's here, a model checker's in its
/// test.
mod sync {
    pub(super) use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering, fence};

    pub(super) fn spin() {
        std::hint::spin_loop();
    }
}

/// Defines how an [`Engine`](super::Engine) will determine the current time.
///
/// Generally an `Engine` will use a:
/// * [`LiveClock`] for live-trading.
/// * [`HistoricalClock`] for back-testing.
///
/// A [`HistoricalClock`] derives "current time" — and the engine replays events in
/// that order — from each event's `time_exchange`. For aggregated payloads such as
/// candles, `time_exchange` must be the period **end** (`close_time`) to avoid
/// lookahead; see [`rustrade_data::event::MarketEvent::time_exchange`].
///
/// # Two readings
/// [`time`](Self::time) stamps things: when a request was sent, when a run started.
/// [`instant`](Self::instant) measures how long things take, such as an order's in-flight
/// deadline. For a live clock the two differ: wall time can step back or jump forward when the
/// host's clock is set, and a duration measured across such a step comes out wrong.
pub trait EngineClock {
    fn time(&self) -> Timestamp;

    /// A reading of the clock's monotonic time, for measuring how long something takes.
    ///
    /// A later reading is never earlier than an earlier one, and the time between two readings is
    /// the time that passed on this clock. Only readings of one clock, or of its clones, compare
    /// meaningfully: each clock counts from its own origin.
    ///
    /// The default reads [`time`](Self::time), which suits a clock whose time only moves forward,
    /// such as one driven by event timestamps. A clock that follows the host's wall clock should
    /// override it with a monotonic source, as [`LiveClock`] does: otherwise a step of the host's
    /// clock moves the reading too.
    fn instant(&self) -> EngineInstant {
        EngineInstant::from_time(self.time())
    }

    /// Advance the clock's notion of "current time" to `time`, if `time` is later than the
    /// current time (**monotonic** — never regresses).
    ///
    /// Used for engine events that carry no timestamp in their payload but whose effective
    /// instant is derivable from engine state — e.g. [`EngineEvent::ContractExpiry`], whose
    /// handler resolves the expiring instrument's `expiry` and advances the clock to it so a
    /// backtest stamps the synthetic settlement fill at the expiry instant rather than the prior
    /// market tick. Events that already carry their instant on the payload (e.g.
    /// [`EngineEvent::CorporateAction`]'s `effective_time`) advance the clock via the normal
    /// [`TimeExchange`] path in [`Processor::process`] and do not use this method.
    ///
    /// The default implementation is a no-op, correct for clocks that derive time externally
    /// (e.g. [`LiveClock`], which reads `Timestamp::now()`). [`HistoricalClock`] overrides it.
    ///
    /// # Implementors
    /// If your [`time`](Self::time) is derived from the timestamps of processed events (like
    /// [`HistoricalClock`]) rather than a live wall-clock source, you **must** override this
    /// method. The default no-op would otherwise silently prevent payload-timeless events such as
    /// [`EngineEvent::ContractExpiry`] from advancing your clock to their derived instant —
    /// reproducing the stale-stamp bug this method exists to fix.
    fn advance_to(&self, _time: Timestamp) {}
}

/// A reading of an [`EngineClock`]'s monotonic time: see [`EngineClock::instant`].
///
/// It is the time elapsed since the clock's origin, so readings of one clock order by when they
/// were taken and differ by the time between them. Readings of different clocks do not compare.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct EngineInstant {
    /// Nanoseconds since the clock's origin. Signed, so that an instant estimated from a wall
    /// time older than the origin, as the in-flight watch makes for an order it was not told of,
    /// can lie before it. Any `Duration` either way fits.
    nanos: i128,
}

impl EngineInstant {
    const NANOS_PER_SEC: i128 = 1_000_000_000;

    /// The reading `elapsed` after the clock's origin.
    ///
    /// For an [`EngineClock`] that keeps its own monotonic source: count from a fixed origin, such
    /// as the instant the clock was created at.
    pub const fn from_elapsed(elapsed: Duration) -> Self {
        Self {
            nanos: nanos(elapsed),
        }
    }

    /// The reading of a clock whose monotonic time is its time: the time since
    /// [`Timestamp::MIN`]. What [`EngineClock::instant`] returns by default.
    fn from_time(time: Timestamp) -> Self {
        // `MIN` is the earliest `Timestamp`, so the difference is never negative.
        Self::from_elapsed(
            Duration::try_from(time.duration_since(Timestamp::MIN)).unwrap_or_default(),
        )
    }

    /// The reading `duration` after this one.
    pub fn saturating_add(self, duration: Duration) -> Self {
        Self {
            nanos: self.nanos.saturating_add(nanos(duration)),
        }
    }

    /// The time from `earlier` to this reading, or zero if `earlier` is later, or
    /// [`Duration::MAX`] if it is longer than that.
    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        let since = self.nanos.saturating_sub(earlier.nanos).max(0);
        let Ok(secs) = u64::try_from(since / Self::NANOS_PER_SEC) else {
            return Duration::MAX;
        };
        // A remainder of a division by a billion always fits: the fallback is never taken.
        let subsec = u32::try_from(since % Self::NANOS_PER_SEC).unwrap_or_default();
        Duration::new(secs, subsec)
    }

    /// The reading `duration` before this one, which may be before the clock's origin.
    pub(crate) fn saturating_sub(self, duration: Duration) -> Self {
        Self {
            nanos: self.nanos.saturating_sub(nanos(duration)),
        }
    }
}

/// `duration` in nanoseconds. Any `Duration` fits an `i128`: at most about 1.8e28.
const fn nanos(duration: Duration) -> i128 {
    // Widening casts: `u64` and `u32` both fit an `i128`.
    duration.as_secs() as i128 * EngineInstant::NANOS_PER_SEC + duration.subsec_nanos() as i128
}

/// Defines how to extract an "exchange timestamp" from an event.
///
/// Used by a [`HistoricalClock`] to assist deriving the "current" `Engine` time.
/// The returned instant is the event's position on the engine timeline — for
/// candles and other windowed data it is the period **end** (`close_time`); see
/// [`rustrade_data::event::MarketEvent::time_exchange`] for the full contract.
pub trait TimeExchange {
    fn time_exchange(&self) -> Option<Timestamp>;
}

/// Live `Clock` using `Timestamp::now()`.
///
/// Its [`time`](EngineClock::time) follows the host's wall clock, unadjusted. That clock can step
/// back or jump forward: an NTP step, a manual change, a virtual machine resumed after a pause. So
/// two stamps from it can be out of order, and the difference between them is not the time that
/// passed.
///
/// Durations, such as an order's in-flight deadline, are measured on its
/// [`instant`](EngineClock::instant) instead: the host's monotonic clock
/// ([`std::time::Instant`]), which no setting of the wall clock moves. On some platforms, Linux
/// among them, the monotonic clock does not advance while the host is suspended, so a duration
/// that spans a suspension leaves it out.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct LiveClock;

impl EngineClock for LiveClock {
    fn time(&self) -> Timestamp {
        Timestamp::now()
    }

    /// The time since the process first read a `LiveClock`'s instant.
    fn instant(&self) -> EngineInstant {
        static ORIGIN: OnceLock<std::time::Instant> = OnceLock::new();
        // The origin is read first, so `now` is never before it.
        let origin = *ORIGIN.get_or_init(std::time::Instant::now);
        EngineInstant::from_elapsed(std::time::Instant::now().saturating_duration_since(origin))
    }
}

impl<Event> Processor<&Event> for LiveClock {
    type Audit = ();

    fn process(&mut self, _: &Event) -> Self::Audit {}
}

/// Live `Clock` measured on tokio's clock: the wall-clock instant it was created at, plus the
/// [`tokio::time::Instant`] time elapsed since.
///
/// For tests of a live setup, such as paper trading on a
/// [`PaperMarketFeed`](crate::execution::paper::PaperMarketFeed), under tokio's paused time
/// (`#[tokio::test(start_paused = true)]`): it moves only as tokio's clock does, so a test that
/// advances time sees every timer and every stamp move together, where [`LiveClock`] would not move
/// at all.
///
/// It never moves backwards, but after it is created it follows tokio's monotonic clock rather
/// than the system clock, so it drifts from `Timestamp::now()` by however the system clock is
/// adjusted later. Live trading wants [`LiveClock`].
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub struct TokioClock {
    anchor_time: Timestamp,
    anchor_instant: tokio::time::Instant,
}

impl TokioClock {
    /// A clock reading `time` now, and moving on with tokio's clock from here.
    pub fn starting_at(time: Timestamp) -> Self {
        Self {
            anchor_time: time,
            anchor_instant: tokio::time::Instant::now(),
        }
    }
}

impl EngineClock for TokioClock {
    /// Saturates at [`Timestamp::MAX`] rather than overflowing, which takes a start within the
    /// time elapsed of the end of that range.
    fn time(&self) -> Timestamp {
        SignedDuration::try_from(self.anchor_instant.elapsed())
            .ok()
            .and_then(|elapsed| self.anchor_time.checked_add(elapsed).ok())
            .unwrap_or(Timestamp::MAX)
    }

    /// The [`tokio::time::Instant`] time elapsed since the clock was created, so paused time
    /// controls it as it does [`time`](EngineClock::time).
    fn instant(&self) -> EngineInstant {
        EngineInstant::from_elapsed(self.anchor_instant.elapsed())
    }
}

impl<Event> Processor<&Event> for TokioClock {
    type Audit = ();

    fn process(&mut self, _: &Event) -> Self::Audit {}
}

/// Historical `Clock` whose "now" is the `time_exchange` of the most recent event processed.
///
/// [`time`](EngineClock::time) is a pure function of the events replayed so far: it returns that
/// timestamp verbatim and never consults the wall clock. Two replays of the same data therefore
/// read the same time at the same point, which is what makes a backtest reproducible — the clock
/// stamps simulated fills, trades and balances through the simulated exchange, and seeds
/// `time_engine_start`/`time_engine_end`, the denominator of every annualised statistic.
///
/// The consequence to know: between events the clock does **not** advance. A strategy that reads
/// `time()` twice without an intervening event sees one instant, and a sparse feed leaves it
/// standing still for as long as the data does. That is the correct reading of simulated time — no
/// simulated time passes where no data does — but it differs from a wall clock, and code that
/// measures elapsed time by differencing `time()` will measure the data rather than itself.
///
/// Its [`instant`](EngineClock::instant) is its time, so durations such as an order's in-flight
/// deadline are measured in simulated time too.
///
/// Note that this cannot be initialised without a starting `last_exchange_timestamp`.
///
/// # Sharing between threads
///
/// Clones share one instant, so advancing any clone advances them all.
/// - [`time`](EngineClock::time) never takes a lock. A read that overlaps an advance retries, and
///   never blocks the advance. A read that finds an advance storing spins until it is done, which
///   takes a few stores, unless the advancing thread is descheduled in between.
/// - Advances ([`advance_to`](EngineClock::advance_to) and [`process`](Processor::process))
///   serialise among themselves: one waits, spinning, while another on a clone is storing. An
///   advance to an instant no later than the current one stores nothing and takes no lock: it
///   waits only as a read does.
/// - Monotonic: whatever order advances on several threads arrive in, the clock ends at the
///   latest instant any of them was given, and a reader never sees it move backwards.
/// - Every `Timestamp` is held exactly, from [`Timestamp::MIN`] to [`Timestamp::MAX`],
///   nanoseconds included.
#[derive(Clone)]
pub struct HistoricalClock {
    inner: Arc<SeqLockInstant>,
}

impl Debug for HistoricalClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoricalClock")
            .field("time_exchange_last", &self.inner.load())
            .finish()
    }
}

impl HistoricalClock {
    /// Construct a new `HistoricalClock` using the provided `last_exchange_time` as a seed.
    pub fn new(last_exchange_time: Timestamp) -> Self {
        Self {
            inner: Arc::new(SeqLockInstant::new(last_exchange_time)),
        }
    }

    /// Whether `self` and `other` are clones of one clock, so advancing either advances both.
    pub(crate) fn is_shared_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl EngineClock for HistoricalClock {
    fn time(&self) -> Timestamp {
        self.inner.load()
    }

    fn advance_to(&self, time: Timestamp) {
        // Monotonic: an earlier or equal `time` leaves the clock where it is.
        self.inner.advance(time.into());
    }
}

impl<Event> Processor<&Event> for HistoricalClock
where
    Event: Debug + TimeExchange,
{
    type Audit = ();

    fn process(&mut self, event: &Event) -> Self::Audit {
        let Some(time_event_exchange) = event.time_exchange() else {
            debug!(?event, "HistoricalClock found no timestamp in event");
            return;
        };

        // Decided and stored at once, so that another clone's concurrent advance cannot fall
        // between the comparison and the store. Logged after, outside the store. Compared as raw
        // instants: the held instant is rebuilt as a `Timestamp` only to be logged.
        let time_event = RawInstant::from(time_event_exchange);
        let held = self.inner.advance(time_event);

        // Input event is as recent or more recent
        if time_event >= held {
            debug!(
                ?event,
                time_exchange_last_current = ?held.to_timestamp(),
                time_update = ?time_event_exchange,
                "HistoricalClock updating based on input event time_exchange"
            );
            return;
        };
        let time_exchange_last = held.to_timestamp();

        // Input event is older, so log at varying degrees of severity
        let time_diff_secs = time_event_exchange
            .duration_since(time_exchange_last)
            .as_secs()
            .abs();

        if time_diff_secs < 1 {
            debug!(
                ?event,
                time_exchange_last_current = ?time_exchange_last,
                time_update = ?time_event_exchange,
                time_diff_secs,
                "HistoricalClock received out-of-order events"
            );
        } else if time_diff_secs < 30 {
            warn!(
                ?event,
                time_exchange_last_current = ?time_exchange_last,
                time_update = ?time_event_exchange,
                time_diff_secs,
                "HistoricalClock received out-of-order events"
            );
        } else {
            error!(
                ?event,
                time_exchange_last_current = ?time_exchange_last,
                time_update = ?time_event_exchange,
                time_diff_secs,
                "HistoricalClock received out-of-order events"
            );
        }
    }
}

impl<MarketEventKind: Debug> TimeExchange for EngineEvent<MarketEventKind> {
    fn time_exchange(&self) -> Option<Timestamp> {
        match self {
            Self::Market(MarketStreamEvent::Item(event)) => Some(event.time_exchange),
            Self::Account(AccountStreamEvent::Item(event)) => match &event.kind {
                AccountEventKind::Snapshot(snapshot) => snapshot.time_most_recent(),
                AccountEventKind::BalanceSnapshot(balance) => Some(balance.0.time_exchange),
                AccountEventKind::BalanceStreamUpdate(update) => Some(update.0.time_exchange),
                AccountEventKind::InstrumentBalanceUpdate(update) => {
                    // Per-pair isolated balance update — advance on its event time, consistent with
                    // its asset-keyed sibling `BalanceStreamUpdate`.
                    Some(update.balance.time_exchange)
                }
                AccountEventKind::InstrumentBalanceSnapshot(snapshot) => {
                    Some(snapshot.balance.time_exchange)
                }
                AccountEventKind::OrderSnapshot(order) => order.0.order.state.time_exchange(),
                AccountEventKind::OrderAmended(response) => response
                    .state
                    .as_ref()
                    .map(|amended| amended.open.time_exchange)
                    .ok(),
                AccountEventKind::OrderCancelled(response) => response
                    .state
                    .as_ref()
                    .map(|cancelled| cancelled.time_exchange)
                    .ok(),
                AccountEventKind::Trade(trade) => Some(trade.time_exchange),
                AccountEventKind::CashFlow(flow) => Some(flow.time_exchange),
                AccountEventKind::Notice(notice) => Some(notice.time_exchange),
                AccountEventKind::MarginDebt(update) => Some(update.time_exchange),
                // Not the venue's time but the driver's, which in a simulation is the simulated
                // time the deadline fell due: the clock must reach it, or the cancel the engine
                // sends would be stamped before the deadline it answers.
                AccountEventKind::OrderDeadline(deadline) => Some(deadline.deadline),
                // As for `EngineEvent::CorporateAction`, below.
                AccountEventKind::CorporateAction(action) => Some(action.effective_time),
                _ => None,
            },
            // The corporate action carries its own resolved effective instant, so the
            // `HistoricalClock` advances to it — the adjustment is ordered and stamped exactly
            // (no look-ahead onto the prior session's market events).
            Self::CorporateAction { effective_time, .. } => Some(*effective_time),
            _ => None,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::engine::state::position::SplitRoundingPolicy;
    use jiff::{civil, tz::Offset};
    use rust_decimal::Decimal;
    use rustrade_data::{event::MarketEvent, streams::reconnect};
    use rustrade_execution::{AccountEvent, corporate_action::VenueCorporateAction};
    use rustrade_instrument::{
        corporate_action::{CorporateActionKind, SplitRatio},
        exchange::{ExchangeId, ExchangeIndex},
        instrument::InstrumentIndex,
    };

    fn market_event(time_exchange: Timestamp) -> EngineEvent<()> {
        EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
            time_exchange,
            time_received: Default::default(),
            exchange: ExchangeId::BinanceSpot,
            instrument: InstrumentIndex::new(0),
            kind: (),
        }))
    }

    #[test]
    fn test_historical_clock_process() {
        #[derive(Debug)]
        struct TestCase {
            name: &'static str,
            time_initial: Timestamp,
            input_events: Vec<EngineEvent<()>>,
            expected_time_exchange_last: Timestamp,
        }

        // Create a fixed initial time to use as a base
        let time_base = Timestamp::MIN;

        // Util for adding time
        let plus_ms = |ms: i64| {
            time_base
                .checked_add(SignedDuration::from_millis(ms))
                .unwrap()
        };

        let cases = [
            // TC0: Basic case - single event in order
            TestCase {
                name: "single event in order",
                time_initial: time_base,
                input_events: vec![market_event(plus_ms(1000))],
                expected_time_exchange_last: plus_ms(1000),
            },
            // TC1: Out of order event - earlier than current
            TestCase {
                name: "out of order event - earlier than current",
                time_initial: plus_ms(1000),
                input_events: vec![market_event(plus_ms(500))],
                expected_time_exchange_last: plus_ms(1000), // Should not update
            },
            // TC2: Equal timestamp event
            TestCase {
                name: "equal timestamp event",
                time_initial: plus_ms(1000),
                input_events: vec![market_event(plus_ms(1000))],
                expected_time_exchange_last: plus_ms(1000), // Should maintain current time
            },
            // TC3: Multiple events in order
            TestCase {
                name: "multiple events in order",
                time_initial: time_base,
                input_events: vec![
                    market_event(plus_ms(1000)),
                    market_event(plus_ms(2000)),
                    market_event(plus_ms(3000)),
                ],
                expected_time_exchange_last: plus_ms(3000),
            },
            // TC4: Multiple events out of order
            TestCase {
                name: "multiple events out of order",
                time_initial: time_base,
                input_events: vec![
                    market_event(plus_ms(3000)),
                    market_event(plus_ms(1000)),
                    market_event(plus_ms(2000)),
                ],
                expected_time_exchange_last: plus_ms(3000),
            },
            // TC5: Event with no timestamp
            TestCase {
                name: "event with no timestamp",
                time_initial: plus_ms(1000),
                input_events: vec![EngineEvent::Market(MarketStreamEvent::Reconnecting(
                    ExchangeId::BinanceSpot,
                ))],
                expected_time_exchange_last: plus_ms(1000), // Should not update
            },
            // TC6: Mixed events with and without timestamps
            TestCase {
                name: "mixed events with and without timestamps",
                time_initial: time_base,
                input_events: vec![
                    market_event(plus_ms(1000)),
                    EngineEvent::Market(MarketStreamEvent::Reconnecting(ExchangeId::BinanceSpot)),
                    market_event(plus_ms(2000)),
                ],
                expected_time_exchange_last: plus_ms(2000),
            },
        ];

        for (index, test) in cases.iter().enumerate() {
            // Setup clock with initial time
            let mut clock = HistoricalClock::new(test.time_initial);

            // Process all events
            for event in test.input_events.iter() {
                clock.process(event);
            }

            assert_eq!(
                clock.time(),
                test.expected_time_exchange_last,
                "TC{} ({}) failed - incorrect time_exchange_last",
                index,
                test.name
            );
        }
    }

    /// Simulated time advances with the data, never with the host.
    ///
    /// This is the property the whole clock exists for: it stamps simulated fills, trades and
    /// balances, so any wall-clock component would make two replays of one dataset disagree. The
    /// assertion is deliberately the exact inverse of what this test asserted while `time()`
    /// interpolated between events.
    #[test]
    fn test_historical_clock_time_does_not_advance_with_wall_clock() {
        let time_base = Timestamp::MIN;
        let clock = HistoricalClock::new(time_base);

        let time_1 = clock.time();
        spin_sleep::sleep(std::time::Duration::from_millis(100));
        let time_2 = clock.time();

        assert_eq!(
            time_1, time_base,
            "a clock that has processed no event reads its seed"
        );
        assert_eq!(
            time_2, time_1,
            "100ms of wall time passed and no event did, so simulated time must not move"
        );

        // An event is the only thing that advances it.
        let mut clock = clock;
        clock.process(&market_event(
            time_base.checked_add(SignedDuration::from_secs(7)).unwrap(),
        ));

        assert_eq!(
            clock.time(),
            time_base.checked_add(SignedDuration::from_secs(7)).unwrap(),
            "processing an event advances the clock to that event's time_exchange"
        );
    }

    fn corporate_action_event(effective_time: Timestamp) -> EngineEvent<()> {
        EngineEvent::CorporateAction {
            id: "test-split".into(),
            instrument: InstrumentIndex::new(0),
            kind: CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(Decimal::new(2, 0)).unwrap(),
            },
            policy: SplitRoundingPolicy::Fractional,
            effective_time,
        }
    }

    #[test]
    fn test_corporate_action_advances_clock_to_effective_time() {
        // Midnight UTC of the effective date, plus two intraday market events on that date.
        let effective: Timestamp = "2026-06-22T00:00:00Z".parse().unwrap();
        let intraday_open =
            effective + SignedDuration::from_hours(13) + SignedDuration::from_mins(30);
        let intraday_later = intraday_open + SignedDuration::from_hours(2);

        // The event reports its `effective_time` as its exchange time.
        assert_eq!(
            corporate_action_event(effective).time_exchange(),
            Some(effective),
            "CorporateAction must report effective_time as its exchange time"
        );
        let announced = EngineEvent::<()>::Account(reconnect::Event::Item(AccountEvent {
            exchange: ExchangeIndex(0),
            kind: AccountEventKind::CorporateAction(VenueCorporateAction::new(
                "test-split".into(),
                InstrumentIndex::new(0),
                CorporateActionKind::UndoStockSplit { id: "split".into() },
                SplitRoundingPolicy::Fractional,
                effective,
            )),
        }));
        assert_eq!(
            announced.time_exchange(),
            Some(effective),
            "and so does one a venue announces"
        );

        // In-order: the midnight split precedes that day's intraday events — the clock
        // advances to the split, then monotonically through the intraday prints.
        let mut clock = HistoricalClock::new(effective - SignedDuration::from_hours(24));
        clock.process(&corporate_action_event(effective));
        assert_eq!(clock.time(), effective);
        clock.process(&market_event(intraday_open));
        assert_eq!(clock.time(), intraday_open);
        clock.process(&market_event(intraday_later));
        assert_eq!(clock.time(), intraday_later);

        // Out-of-order safety: a midnight split arriving after that day's intraday events
        // must not regress the clock (same monotonic guard as any other event).
        let mut clock = HistoricalClock::new(intraday_later);
        clock.process(&corporate_action_event(effective));
        assert_eq!(
            clock.time(),
            intraday_later,
            "an earlier midnight split must not regress time_exchange_last"
        );
    }

    #[test]
    fn test_historical_clock_advance_to_is_monotonic() {
        let base = Timestamp::MIN;
        let later = base + SignedDuration::from_hours(24 * 365);

        // Advancing forward moves time_exchange_last to the target (the ContractExpiry use-case:
        // jump the clock to a far-future contract expiry before stamping the settlement fill).
        let clock = HistoricalClock::new(base);
        clock.advance_to(later);
        assert_eq!(clock.time(), later);

        // Advancing to an earlier — or equal — instant is a no-op: the clock never regresses.
        clock.advance_to(base);
        assert_eq!(clock.time(), later);
        clock.advance_to(later);
        assert_eq!(clock.time(), later);
    }

    /// Every `Timestamp` round-trips through the clock exactly: the extremes, which builders seed
    /// it with, and instants before 1970, whose sub-second part `Timestamp` gives a negative sign.
    #[test]
    fn historical_clock_holds_every_instant_exactly() {
        let before_epoch = Timestamp::new(-1, -500_000_000).unwrap();
        let sub_microsecond = Timestamp::new(-1, 999_999_999).unwrap();
        let second_before_the_end = Timestamp::MAX - SignedDuration::from_secs(1);

        for time in [
            Timestamp::MIN,
            Timestamp::MAX,
            Timestamp::UNIX_EPOCH,
            before_epoch,
            sub_microsecond,
            second_before_the_end,
        ] {
            assert_eq!(
                HistoricalClock::new(time).time(),
                time,
                "seeded with {time:?}"
            );

            let clock = HistoricalClock::new(Timestamp::MIN);
            clock.advance_to(time);
            assert_eq!(clock.time(), time, "advanced to {time:?}");

            let mut clock = HistoricalClock::new(Timestamp::MIN);
            clock.process(&market_event(time));
            assert_eq!(clock.time(), time, "processed an event at {time:?}");
        }
    }

    /// The seqlock compares instants as seconds then nanoseconds, which must order them exactly as
    /// `Timestamp` does, either side of the epoch, where `Timestamp` gives the nanoseconds the
    /// sign of the seconds, and at both ends of the range too.
    #[test]
    fn raw_instants_order_as_their_timestamps() {
        let at = |h, m, s, nanos| {
            Offset::UTC
                .to_timestamp(civil::date(2016, 12, 31).at(h, m, s, nanos))
                .unwrap()
        };
        let times = [
            Timestamp::MIN,
            Timestamp::MIN + SignedDuration::from_nanos(1),
            Timestamp::from_second(-3).unwrap(),
            Timestamp::new(-3, 1).unwrap(),
            Timestamp::new(-2, -500_000_000).unwrap(),
            Timestamp::new(-1, -999_999_999).unwrap(),
            Timestamp::from_second(-1).unwrap(),
            Timestamp::new(-1, 999_999_999).unwrap(),
            Timestamp::UNIX_EPOCH,
            Timestamp::new(0, 1).unwrap(),
            Timestamp::new(0, 999_999_999).unwrap(),
            at(23, 59, 58, 999_999_999),
            at(23, 59, 59, 0),
            at(23, 59, 59, 999_999_999),
            at(0, 0, 0, 0) + SignedDuration::from_hours(24),
            Timestamp::MAX - SignedDuration::from_nanos(1),
            Timestamp::MAX,
        ];

        for a in times {
            assert_eq!(RawInstant::from(a).to_timestamp(), a, "{a:?} round trip");
            for b in times {
                assert_eq!(
                    RawInstant::from(a).cmp(&RawInstant::from(b)),
                    a.cmp(&b),
                    "{a:?} against {b:?}"
                );
            }
        }
    }

    /// Neither `advance_to` nor `process` moves the clock backwards, including from the largest
    /// instant, and an event at the current instant leaves it there.
    #[test]
    fn historical_clock_never_moves_backwards() {
        let max = Timestamp::MAX;
        let earlier = max - SignedDuration::from_nanos(1);

        let mut clock = HistoricalClock::new(max);
        clock.advance_to(earlier);
        assert_eq!(clock.time(), max);
        clock.process(&market_event(earlier));
        assert_eq!(clock.time(), max);
        clock.process(&market_event(Timestamp::MIN));
        assert_eq!(clock.time(), max);

        // An event at the current instant is accepted, and changes nothing.
        clock.process(&market_event(max));
        assert_eq!(clock.time(), max);

        // One nanosecond later is an advance.
        let mut clock = HistoricalClock::new(earlier);
        clock.process(&market_event(max));
        assert_eq!(clock.time(), max);
    }

    /// `process` logs an event at the clock's instant or later at `DEBUG`, and an older one by how
    /// much older it is: `DEBUG` within a second, `WARN` within 30 seconds, `ERROR` beyond.
    #[test]
    fn historical_clock_logs_an_older_event_by_how_late_it_is() {
        use tracing::Level;

        let base = Timestamp::UNIX_EPOCH + SignedDuration::from_hours(24);
        let cases = [
            (
                "a minute later",
                SignedDuration::from_secs(60),
                Level::DEBUG,
            ),
            ("at the same instant", SignedDuration::ZERO, Level::DEBUG),
            (
                "half a second older",
                -SignedDuration::from_millis(500),
                Level::DEBUG,
            ),
            (
                "10 seconds older",
                -SignedDuration::from_secs(10),
                Level::WARN,
            ),
            (
                "a minute older",
                -SignedDuration::from_secs(60),
                Level::ERROR,
            ),
        ];

        for (name, offset, expected) in cases {
            let mut clock = HistoricalClock::new(base);
            let levels = levels_logged(|| clock.process(&market_event(base + offset)));
            assert_eq!(levels, [expected], "an event {name}");
            assert_eq!(clock.time(), base.max(base + offset), "an event {name}");
        }
    }

    /// Runs `f` and returns the level of each `tracing` event it emitted on this thread.
    fn levels_logged(f: impl FnOnce()) -> Vec<tracing::Level> {
        let ((), events) = rustrade_instrument::test_utils::logs::capture(f);
        events.iter().map(|event| event.level).collect()
    }

    /// `Debug` shows the instant held, as the clock's only state.
    #[test]
    fn historical_clock_debug_shows_its_instant() {
        let clock = HistoricalClock::new(Timestamp::UNIX_EPOCH);
        assert_eq!(
            format!("{clock:?}"),
            "HistoricalClock { time_exchange_last: 1970-01-01T00:00:00Z }"
        );
    }

    /// Clones share one instant: advancing either, by `advance_to` or by `process`, advances both.
    /// A clock built separately with the same seed does not.
    #[test]
    fn historical_clock_clones_share_one_instant() {
        let base = Timestamp::UNIX_EPOCH;
        let mut clock = HistoricalClock::new(base);
        let clone = clock.clone();
        let separate = HistoricalClock::new(base);

        assert!(clock.is_shared_with(&clone));
        assert!(clone.is_shared_with(&clock));
        assert!(!clock.is_shared_with(&separate));

        clone.advance_to(base + SignedDuration::from_secs(1));
        assert_eq!(clock.time(), base + SignedDuration::from_secs(1));

        clock.process(&market_event(base + SignedDuration::from_secs(2)));
        assert_eq!(clone.time(), base + SignedDuration::from_secs(2));

        assert_eq!(separate.time(), base);
    }

    /// Clones advanced from several threads end at the latest instant any of them was given, and a
    /// reader running alongside never sees the clock move backwards or read an instant no writer
    /// stored.
    #[test]
    fn historical_clock_advances_from_several_threads() {
        // Few iterations under Miri, which interprets every step.
        const STEPS: i64 = if cfg!(miri) { 20 } else { 2_000 };
        const WRITERS: i64 = 4;

        let base = Timestamp::UNIX_EPOCH;
        // Writer `w` stores `base + (step * WRITERS + w)` seconds and as many nanoseconds, so a
        // read mixing two writes' seconds and nanoseconds does not have this shape.
        let instant = |n: i64| base + SignedDuration::from_secs(n) + SignedDuration::from_nanos(n);
        let clock = HistoricalClock::new(base);

        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                let mut clock = clock.clone();
                scope.spawn(move || {
                    for step in 0..STEPS {
                        let n = step * WRITERS + writer;
                        if n % 2 == 0 {
                            clock.advance_to(instant(n));
                        } else {
                            clock.process(&market_event(instant(n)));
                        }
                    }
                });
            }

            let reader = clock.clone();
            scope.spawn(move || {
                let mut previous = base;
                for _ in 0..STEPS * WRITERS {
                    let time = reader.time();
                    assert!(time >= previous, "{time:?} read after {previous:?}");
                    let elapsed = time.duration_since(base);
                    assert_eq!(
                        i64::from(elapsed.subsec_nanos()),
                        elapsed.as_secs(),
                        "{time:?} mixes two writes"
                    );
                    previous = time;
                }
            });
        });

        assert_eq!(clock.time(), instant(STEPS * WRITERS - 1));
    }

    /// A cash flow is stamped with the venue's time, so a historical clock advances on one as it
    /// does on a trade.
    #[test]
    fn a_cash_flow_reports_its_time_exchange() {
        use rustrade_execution::{
            AccountEvent, AccountEventKind,
            cash_flow::{CashFlow, CashFlowKind},
        };
        use rustrade_instrument::{asset::AssetIndex, exchange::ExchangeIndex};

        let time = Timestamp::MIN + SignedDuration::from_hours(1);
        let event: EngineEvent<()> =
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent::new(
                ExchangeIndex(0),
                AccountEventKind::CashFlow(CashFlow::new(
                    CashFlowKind::BorrowFee {
                        rate: None,
                        quantity: None,
                    },
                    AssetIndex(0),
                    Decimal::NEGATIVE_ONE,
                    Some(InstrumentIndex::new(0)),
                    time,
                    None,
                )),
            )));

        assert_eq!(event.time_exchange(), Some(time));
    }

    /// An amend's answer is stamped with the time the venue reports the amended order at, so a
    /// historical clock advances on one as it does on a cancel's answer.
    #[test]
    fn an_amend_answer_reports_its_time_exchange() {
        use rustrade_execution::{
            AccountEvent, AccountEventKind,
            order::{
                OrderKey, OrderKind,
                amend::Amended,
                id::{ClientOrderId, OrderId, StrategyId},
                request::OrderResponseAmend,
                state::Open,
            },
        };
        use rustrade_instrument::{asset::AssetIndex, exchange::ExchangeIndex};

        let time = Timestamp::MIN + SignedDuration::from_hours(1);
        let open = Open::new(OrderId::new("1").into(), time, Decimal::ZERO);
        let event: EngineEvent<()> =
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent::new(
                ExchangeIndex(0),
                AccountEventKind::<ExchangeIndex, AssetIndex, InstrumentIndex>::OrderAmended(
                    OrderResponseAmend {
                        key: OrderKey::new(
                            ExchangeIndex(0),
                            InstrumentIndex::new(0),
                            StrategyId::new("s"),
                            ClientOrderId::new("c"),
                        ),
                        state: Ok(Amended::new(
                            open,
                            Some(Decimal::ONE),
                            Decimal::ONE,
                            OrderKind::Limit,
                            None,
                        )),
                    },
                ),
            )));

        assert_eq!(event.time_exchange(), Some(time));
    }

    /// A margin debt change is stamped with the venue's time, so a historical clock advances on
    /// one as it does on a balance update.
    #[test]
    fn a_margin_debt_update_reports_its_time_exchange() {
        use rustrade_execution::{
            AccountEvent, AccountEventKind,
            balance::MarginDetails,
            margin_debt::{MarginDebtKind, MarginDebtUpdate},
        };
        use rustrade_instrument::{asset::AssetIndex, exchange::ExchangeIndex};

        let time = Timestamp::MIN + SignedDuration::from_hours(1);
        let event: EngineEvent<()> =
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent::new(
                ExchangeIndex(0),
                AccountEventKind::MarginDebt(MarginDebtUpdate::new(
                    AssetIndex(0),
                    None,
                    MarginDetails {
                        borrowed: Decimal::ONE,
                        interest: Decimal::ZERO,
                    },
                    MarginDebtKind::Borrow,
                    "BORROW".into(),
                    time,
                )),
            )));

        assert_eq!(event.time_exchange(), Some(time));
    }

    /// An isolated pair's balance snapshot is stamped with the time of the state it reads, so a
    /// historical clock advances on one as it does on an account-wide balance snapshot.
    #[test]
    fn an_instrument_balance_snapshot_reports_its_time_exchange() {
        use rustrade_execution::{
            AccountEvent, AccountEventKind, InstrumentBalanceSnapshot,
            balance::{AssetBalance, Balance},
        };
        use rustrade_instrument::{asset::AssetIndex, exchange::ExchangeIndex};

        let time = Timestamp::MIN + SignedDuration::from_hours(1);
        let event: EngineEvent<()> =
            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent::new(
                ExchangeIndex(0),
                AccountEventKind::InstrumentBalanceSnapshot(InstrumentBalanceSnapshot::new(
                    InstrumentIndex::new(0),
                    AssetBalance::new(
                        AssetIndex(0),
                        Balance::new(Decimal::ONE, Decimal::ONE),
                        time,
                    ),
                )),
            )));

        assert_eq!(event.time_exchange(), Some(time));
    }

    /// A `TokioClock` reads its start, then moves exactly as far as tokio's clock does.
    #[tokio::test(start_paused = true)]
    async fn a_tokio_clock_moves_with_tokios_clock() {
        let start = Timestamp::from_second(1_700_000_000).unwrap();
        let clock = TokioClock::starting_at(start);
        assert_eq!(clock.time(), start);

        tokio::time::advance(std::time::Duration::from_millis(1_500)).await;
        assert_eq!(clock.time(), start + SignedDuration::from_millis(1_500));
    }

    /// A `TokioClock`'s instant counts tokio's time from the clock's creation, so paused time
    /// controls deadlines as it does stamps.
    #[tokio::test(start_paused = true)]
    async fn a_tokio_clocks_instant_moves_with_tokios_clock() {
        let clock = TokioClock::starting_at(Timestamp::UNIX_EPOCH);
        let copy = clock;
        assert_eq!(clock.instant(), EngineInstant::from_elapsed(Duration::ZERO));

        tokio::time::advance(Duration::from_millis(1_500)).await;
        assert_eq!(
            clock.instant(),
            EngineInstant::from_elapsed(Duration::from_millis(1_500))
        );
        assert_eq!(
            copy.instant(),
            clock.instant(),
            "a copy counts from the same origin"
        );
    }

    /// A `LiveClock`'s instant never moves back, and every `LiveClock` counts from one origin.
    #[test]
    fn a_live_clocks_instant_moves_forward() {
        let first = LiveClock.instant();
        std::thread::sleep(Duration::from_millis(2));
        let second = LiveClock.instant();
        assert!(
            second.saturating_duration_since(first) >= Duration::from_millis(2),
            "{first:?} then {second:?}"
        );
    }

    /// A `HistoricalClock`'s instant is its time, so it moves with the events and never back.
    #[test]
    fn a_historical_clocks_instant_is_its_time() {
        let base = Timestamp::MIN;
        let clock = HistoricalClock::new(base);
        assert_eq!(clock.instant(), EngineInstant::from_elapsed(Duration::ZERO));

        clock.advance_to(base + SignedDuration::from_hours(24));
        let day = Duration::from_secs(24 * 60 * 60);
        assert_eq!(clock.instant(), EngineInstant::from_elapsed(day));
        clock.advance_to(base);
        assert_eq!(clock.instant(), EngineInstant::from_elapsed(day));

        let latest = HistoricalClock::new(Timestamp::MAX).instant();
        assert!(latest > clock.instant(), "the whole range maps in order");
    }

    #[test]
    fn engine_instants_add_and_subtract_saturating() {
        let five = EngineInstant::from_elapsed(Duration::from_secs(5));
        let seven = five.saturating_add(Duration::from_secs(2));
        assert_eq!(seven, EngineInstant::from_elapsed(Duration::from_secs(7)));
        assert_eq!(
            seven.saturating_duration_since(five),
            Duration::from_secs(2)
        );
        assert_eq!(five.saturating_duration_since(seven), Duration::ZERO);
        assert_eq!(
            five.saturating_sub(Duration::from_secs(2)),
            EngineInstant::from_elapsed(Duration::from_secs(3))
        );
        let before_origin = five.saturating_sub(Duration::from_secs(9));
        assert!(before_origin < EngineInstant::from_elapsed(Duration::ZERO));
        assert_eq!(
            five.saturating_duration_since(before_origin),
            Duration::from_secs(9)
        );

        let latest = EngineInstant::from_elapsed(Duration::MAX);
        assert_eq!(
            latest.saturating_duration_since(EngineInstant::from_elapsed(Duration::ZERO)),
            Duration::MAX
        );
        assert_eq!(
            latest.saturating_duration_since(before_origin),
            Duration::MAX,
            "longer than a Duration holds"
        );
        let sub_second = Duration::new(3, 999_999_999);
        assert_eq!(
            EngineInstant::from_elapsed(sub_second)
                .saturating_duration_since(EngineInstant::from_elapsed(Duration::ZERO)),
            sub_second
        );
    }
}
