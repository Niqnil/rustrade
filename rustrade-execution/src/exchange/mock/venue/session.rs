//! Trading sessions: when each instrument's session is open, and so whether its orders match,
//! under the [`ClosedSessionPolicy`] its [`SessionConfig`] names. See [`ClosedSessionPolicy`] for
//! what the venue does while a session is closed.

use super::SimulatedVenue;
use crate::{
    client::mock::{ClosedSessionPolicy, SessionCalendarConfig, SessionConfig},
    market::MarketBar,
};
use fnv::{FnvHashMap, FnvHashSet};
use jiff::{SignedDuration, Timestamp};
use rustrade_instrument::{
    calendar::{CalendarError, SessionCalendar},
    instrument::name::InstrumentNameExchange,
};
use std::{cmp::Ordering, sync::Arc, time::Duration};
use tracing::warn;

/// The trading session one instrument keeps, resolved from its [`SessionConfig`] when the venue is
/// built.
#[derive(Debug, Clone)]
pub(super) enum SessionRule {
    /// Sessions under `calendar`, with orders handled as `when_closed` says between them.
    Calendar {
        calendar: Arc<dyn SessionCalendar>,
        when_closed: ClosedSessionPolicy,
    },
    /// Trading around the clock: no session calendar, never closed.
    Continuous,
}

impl SessionRule {
    /// The rule `config` names.
    pub(super) fn of(config: &SessionConfig) -> Self {
        match &config.calendar {
            SessionCalendarConfig::Daily(daily) => Self::Calendar {
                calendar: Arc::new(daily.clone()),
                when_closed: config.when_closed,
            },
            SessionCalendarConfig::Continuous => Self::Continuous,
        }
    }

    /// The calendar this rule closes sessions under, or `None` if it trades around the clock.
    pub(super) fn calendar(&self) -> Option<&Arc<dyn SessionCalendar>> {
        match self {
            Self::Calendar { calendar, .. } => Some(calendar),
            Self::Continuous => None,
        }
    }

    /// The calendar whose sessions gate matching, and the policy they gate it under, or `None` if
    /// this rule never gates: it trades around the clock, or under [`ClosedSessionPolicy::Off`].
    fn gate(&self) -> Option<(&dyn SessionCalendar, ClosedSessionPolicy)> {
        match self {
            Self::Calendar {
                calendar,
                when_closed,
            } if !when_closed.is_off() => Some((calendar.as_ref(), *when_closed)),
            _ => None,
        }
    }
}

/// A stretch of time over which an instrument's session is known to be open, or known to be
/// closed, so that judging an instant inside it reads no calendar. A venue caches one per
/// instrument and replaces it once the clock leaves it, about twice a day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionWindow {
    /// In the session from `open` through `close`, the close included.
    Open { open: Timestamp, close: Timestamp },
    /// Out of a session from `from` until `opens`, the next open.
    Closed { from: Timestamp, opens: Timestamp },
}

impl SessionWindow {
    /// The window `at` falls in, under `calendar`.
    ///
    /// # Errors
    /// The calendar's [`CalendarError`] if it cannot place `at`.
    fn at(calendar: &dyn SessionCalendar, at: Timestamp) -> Result<Self, CalendarError> {
        if let Some(session) = calendar.session_at(at)? {
            return Ok(Self::Open {
                open: session.open(),
                close: session.close(),
            });
        }
        // The close itself is outside the session `session_at` answers, but a print stamped there
        // can still trade: the instant belongs to the session it ends.
        if let Ok(before) = at.checked_sub(SignedDuration::from_nanos(1))
            && let Some(session) = calendar.session_at(before)?
            && session.close() == at
        {
            return Ok(Self::Open {
                open: session.open(),
                close: session.close(),
            });
        }
        Ok(Self::Closed {
            from: at,
            opens: calendar.next_open_after(at)?,
        })
    }

    /// Whether `at` falls in this window.
    fn covers(&self, at: Timestamp) -> bool {
        match *self {
            Self::Open { open, close } => open <= at && at <= close,
            Self::Closed { from, opens } => from <= at && at < opens,
        }
    }
}

/// Why an instrument's orders do not match on account of its session: it is closed, or it has
/// opened and nothing has been observed in it yet. See [`ClosedSessionPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionHalt {
    /// The session is closed until `opens`, and orders are handled as `policy` says.
    Closed {
        policy: ClosedSessionPolicy,
        opens: Timestamp,
    },
    /// The session opened at `opened`, and the venue has observed nothing since: the price it
    /// holds is from before the open, which no order is filled against.
    Unobserved { opened: Timestamp },
}

/// What a venue keeps to judge its instruments' sessions: the window each was last judged in, and
/// which instruments it has already warned it cannot judge. Derived from the clock and the
/// calendars alone, so a snapshot keeps none of it.
#[derive(Debug, Clone, Default)]
pub(super) struct SessionCache {
    windows: FnvHashMap<InstrumentNameExchange, SessionWindow>,
    warned: FnvHashSet<InstrumentNameExchange>,
}

impl SessionCache {
    /// The window `instrument` is in at `at` under `calendar`, from the cache when it covers `at`,
    /// else from the calendar, caching the answer. `None`, warning the first time for
    /// `instrument`, if the calendar cannot place `at`.
    fn window(
        &mut self,
        instrument: &InstrumentNameExchange,
        calendar: &dyn SessionCalendar,
        at: Timestamp,
    ) -> Option<SessionWindow> {
        if let Some(window) = self.windows.get(instrument)
            && window.covers(at)
        {
            return Some(*window);
        }
        match SessionWindow::at(calendar, at) {
            Ok(window) => {
                // Looked up before it is entered, so the name is cloned only the first time.
                match self.windows.get_mut(instrument) {
                    Some(cached) => *cached = window,
                    None => {
                        self.windows.insert(instrument.clone(), window);
                    }
                }
                Some(window)
            }
            Err(error) => {
                self.warn_once(instrument, at, &error);
                None
            }
        }
    }

    /// Warns that `instrument`'s session cannot be placed at `at`, the first time only.
    fn warn_once(
        &mut self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
        error: &CalendarError,
    ) {
        if !self.warned.contains(instrument) {
            self.warned.insert(instrument.clone());
            warn!(
                %instrument,
                %at,
                %error,
                "SimulatedVenue cannot place the trading session, so it trades as if the session \
                 were open; later failures for this instrument are not logged"
            );
        }
    }
}

/// Whether an observation stamped `at`, carrying `bar` if any, is outside every session of
/// `calendar`, given the `window` that `at` falls in: see [`ClosedSessionPolicy`]'s `# While
/// closed`.
///
/// An instant, and a bar of no length, are judged where they fall, the close included. A bar of
/// known length covers `(at - period, at]`, and is in a session if any length of it is: a session
/// opened before `at` and closed after the bar began. So the first bar after the close and the last
/// bar before the open, which only touch the session at one instant, are outside it. A bar of
/// unknown length is never outside, since its instant alone cannot say.
///
/// # Errors
/// The calendar's [`CalendarError`] if it cannot say.
fn gates(
    calendar: &dyn SessionCalendar,
    window: SessionWindow,
    at: Timestamp,
    bar: Option<&MarketBar>,
) -> Result<bool, CalendarError> {
    let closed = matches!(window, SessionWindow::Closed { .. });
    let period = match bar {
        None => return Ok(closed),
        Some(MarketBar { period: None, .. }) => return Ok(false),
        Some(MarketBar {
            period: Some(period),
            ..
        }) if period.is_zero() => return Ok(closed),
        Some(MarketBar {
            period: Some(period),
            ..
        }) => *period,
    };
    // A period longer than the clock reaches back covers every session before `at`.
    let Some(start) = bar_start(at, period) else {
        return Ok(false);
    };
    match window {
        SessionWindow::Open { open, .. } if open < at => Ok(false),
        // Closed from `from`, at or before the bar began: no session closed during the bar.
        SessionWindow::Closed { from, .. } if from <= start => Ok(true),
        // Closed at `at`, or open from `at` itself: in a session only if one closed during the
        // bar, after it began and by `at`.
        _ => Ok(calendar.next_close_after(start)? > at),
    }
}

/// Where a bar ending at `at` that lasted `period` began, or `None` if before the clock reaches.
pub(super) fn bar_start(at: Timestamp, period: Duration) -> Option<Timestamp> {
    let period = SignedDuration::try_from(period).ok()?;
    at.checked_sub(period).ok()
}

/// Whether the market a venue last observed, stamped `at` and carrying `bar` if any, holds
/// anything from the session that opened at `open`: stamped after the open, or at it unless it is
/// a bar of known length, which ends at the open and so holds only what came before it.
///
/// `bar` is the last bar observed, which a later observation without one leaves in place, so an
/// observation stamped at the open after such a bar is taken as before the open: an order waits
/// for the next observation rather than fill at a price from before the open.
fn observed_since(open: Timestamp, at: Timestamp, bar: Option<&MarketBar>) -> bool {
    match at.cmp(&open) {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => !bar
            .and_then(|bar| bar.period)
            .is_some_and(|period| !period.is_zero()),
    }
}

impl SimulatedVenue {
    /// The session rule `instrument` trades under: its own from
    /// [`MockExecutionConfig::session_overrides`](crate::client::mock::MockExecutionConfig::session_overrides),
    /// else the venue's, if either is set.
    pub(super) fn session_rule_of(
        &self,
        instrument: &InstrumentNameExchange,
    ) -> Option<&SessionRule> {
        self.session_rules
            .get(instrument)
            .or(self.session_rule.as_ref())
    }

    /// Why an order on `instrument` arriving or amended at `at` does not match on account of its
    /// session, or `None` if its session does not stop it: see [`SessionHalt`].
    ///
    /// `None` too for an instrument whose rule does not gate matching, and, with a warning the
    /// first time for the instrument, when its calendar cannot place `at`.
    pub(super) fn session_halt(
        &mut self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
    ) -> Option<SessionHalt> {
        let Self {
            session_rule,
            session_rules,
            session_cache,
            market,
            ..
        } = self;
        let (calendar, policy) = session_rules
            .get(instrument)
            .or(session_rule.as_ref())?
            .gate()?;
        match session_cache.window(instrument, calendar, at)? {
            SessionWindow::Closed { opens, .. } => Some(SessionHalt::Closed { policy, opens }),
            // Observed since the open, or never observed at all, which the order's own path
            // answers as an unpriced market.
            SessionWindow::Open { open, .. } => market
                .get(instrument)
                .filter(|market| !observed_since(open, market.time_exchange, market.bar.as_ref()))
                .map(|_| SessionHalt::Unobserved { opened: open }),
        }
    }

    /// Whether `bar`, observed for `instrument` at `at`, is the first observation of a session of
    /// the instrument's calendar, so that its open is that session's first trade: the first
    /// session the bar holds anything from is one `previous`, the instant and bar the venue last
    /// observed of the instrument, if any, holds nothing from.
    ///
    /// A bar of known length holds the sessions its span `(at - period, at]` overlaps, as a daily
    /// bar stamped at midnight holds its day's, and one stamped mid-session the end of the day
    /// before's as well. A bar of unknown or zero length holds the session open at `at`, if any.
    /// One of known length stamped at the open ends there, and holds nothing from it.
    ///
    /// A bar that began before the open and ends in the session holds it, and its open, which
    /// traded before the session, is taken as the session's first trade.
    ///
    /// `false` for an instrument trading around the clock, which has no sessions to open, and,
    /// with a warning the first time for the instrument, when its calendar cannot place `at`.
    /// Read whatever the [`ClosedSessionPolicy`], since a calendar's sessions open under every
    /// policy.
    pub(super) fn opens_session(
        &mut self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
        bar: &MarketBar,
        previous: Option<(Timestamp, Option<MarketBar>)>,
    ) -> bool {
        self.first_session_open(instrument, at, bar)
            .is_some_and(|open| {
                !previous.is_some_and(|(time, bar)| observed_since(open, time, bar.as_ref()))
            })
    }

    /// When the first session of `instrument`'s calendar that `bar`, observed at `at`, holds
    /// anything from opened: see [`opens_session`](Self::opens_session). `None` where it holds
    /// none, or there is no calendar to say.
    pub(super) fn first_session_open(
        &mut self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
        bar: &MarketBar,
    ) -> Option<Timestamp> {
        let Self {
            session_rule,
            session_rules,
            session_cache,
            ..
        } = self;
        let Some(calendar) = session_rules
            .get(instrument)
            .or(session_rule.as_ref())
            .and_then(SessionRule::calendar)
        else {
            return None;
        };
        // A bar of no length begins at `at`, and so holds no session but the one open there.
        let start = bar.period.and_then(|period| bar_start(at, period));
        let open = match session_cache.window(instrument, calendar.as_ref(), at) {
            // Begun in this session, or of unknown length: the only session it holds. A shortcut:
            // the calendar would name the same one.
            Some(SessionWindow::Open { open, .. }) if start.is_none_or(|start| open <= start) => {
                open
            }
            // Closed since the bar began, and until after it: it holds no session. A shortcut:
            // the calendar would find none.
            Some(SessionWindow::Closed { from, .. })
                if start.is_some_and(|start| from <= start) =>
            {
                return None;
            }
            // Begun before this session opened, or stamped after a close: the bar may hold more
            // than one session, and its open is from the first. One stamped at the open, which
            // ends there, holds none.
            Some(_) => {
                let Some(start) = start else {
                    return None;
                };
                match calendar.sessions_between(start, at) {
                    Ok(sessions) => match sessions.first() {
                        Some(session) => session.open(),
                        None => return None,
                    },
                    Err(error) => {
                        session_cache.warn_once(instrument, at, &error);
                        return None;
                    }
                }
            }
            None => return None,
        };
        Some(open)
    }

    /// Whether `instrument`'s session stops an observation stamped `at`, carrying `bar` if any,
    /// from matching: see [`ClosedSessionPolicy`]'s `# While closed`.
    ///
    /// `false` for an instrument whose rule does not gate matching, and, with a warning the first
    /// time for the instrument, when its calendar cannot place `at`.
    pub(super) fn session_gates(
        &mut self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
        bar: Option<&MarketBar>,
    ) -> bool {
        let Self {
            session_rule,
            session_rules,
            session_cache,
            ..
        } = self;
        let Some((calendar, _)) = session_rules
            .get(instrument)
            .or(session_rule.as_ref())
            .and_then(SessionRule::gate)
        else {
            return false;
        };
        let Some(window) = session_cache.window(instrument, calendar, at) else {
            return false;
        };
        gates(calendar, window, at, bar).unwrap_or_else(|error| {
            session_cache.warn_once(instrument, at, &error);
            false
        })
    }

    /// [`session_gates`](Self::session_gates), asked without moving anything: from the cached
    /// window when it covers `at`, else from the calendar, caching nothing and warning of nothing.
    /// The two agree: both decide by [`gates`], on the window the same calendar places `at` in.
    pub(super) fn session_would_gate(
        &self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
        bar: Option<&MarketBar>,
    ) -> bool {
        let Some((calendar, _)) = self.session_rule_of(instrument).and_then(SessionRule::gate)
        else {
            return false;
        };
        let window = match self.session_cache.windows.get(instrument) {
            Some(window) if window.covers(at) => *window,
            _ => match SessionWindow::at(calendar, at) {
                Ok(window) => window,
                Err(_) => return false,
            },
        };
        gates(calendar, window, at, bar).unwrap_or(false)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::time;
    use rust_decimal::Decimal;
    use rustrade_instrument::{
        calendar::{DailySession, Session},
        zone,
    };

    /// A calendar that knows no date.
    #[derive(Debug)]
    struct Unplaceable;

    impl SessionCalendar for Unplaceable {
        fn zone(&self) -> &jiff::tz::TimeZone {
            zone::new_york()
        }

        fn session_on(&self, date: jiff::civil::Date) -> Result<Option<Session>, CalendarError> {
            Err(CalendarError::out_of_range(date))
        }
    }

    fn new_york() -> DailySession {
        DailySession::new(
            time(9, 30, 0, 0),
            time(16, 0, 0, 0),
            zone::new_york().clone(),
        )
        .unwrap()
    }

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    // Wednesday 2026-12-02: the session is 14:30–21:00 UTC.
    const OPEN: &str = "2026-12-02T14:30:00Z";
    const CLOSE: &str = "2026-12-02T21:00:00Z";

    #[test]
    fn a_window_runs_from_the_open_through_the_close_and_then_to_the_next_open() {
        let calendar = new_york();
        let open = SessionWindow::Open {
            open: at(OPEN),
            close: at(CLOSE),
        };
        assert_eq!(SessionWindow::at(&calendar, at(OPEN)).unwrap(), open);
        assert_eq!(
            SessionWindow::at(&calendar, at("2026-12-02T18:00:00Z")).unwrap(),
            open
        );
        assert_eq!(SessionWindow::at(&calendar, at(CLOSE)).unwrap(), open);
        assert!(open.covers(at(CLOSE)));

        let after = at("2026-12-02T21:00:00.000000001Z");
        let closed = SessionWindow::at(&calendar, after).unwrap();
        assert_eq!(
            closed,
            SessionWindow::Closed {
                from: after,
                opens: at("2026-12-03T14:30:00Z"),
            }
        );
        assert!(closed.covers(at("2026-12-03T14:29:59Z")));
        assert!(!closed.covers(at("2026-12-03T14:30:00Z")));
        assert!(
            !closed.covers(at(CLOSE)),
            "a closed window starts where it was asked"
        );

        // Friday after the close: closed through the weekend to Monday's open.
        let friday = at("2026-12-04T22:00:00Z");
        assert_eq!(
            SessionWindow::at(&calendar, friday).unwrap(),
            SessionWindow::Closed {
                from: friday,
                opens: at("2026-12-07T14:30:00Z"),
            }
        );
    }

    /// Whether `calendar` gates a bar ending at `when` that lasted `period`.
    fn gates_bar(calendar: &DailySession, when: &str, period: Duration) -> bool {
        let window = SessionWindow::at(calendar, at(when)).unwrap();
        let bar = MarketBar::new(Decimal::ONE, Decimal::ONE, Decimal::ONE, Decimal::ONE)
            .with_period(period);
        gates(calendar, window, at(when), Some(&bar)).unwrap()
    }

    #[test]
    fn a_bar_with_a_period_is_in_a_session_if_any_length_of_it_is() {
        let calendar = new_york();
        let day = Duration::from_secs(86_400);
        let minute = Duration::from_secs(60);
        // A daily bar stamped at midnight New York time after the session.
        assert!(!gates_bar(&calendar, "2026-12-03T05:00:00Z", day));
        // The last minute of the session, stamped at the close.
        assert!(!gates_bar(&calendar, CLOSE, minute));
        // The first minute after the close only touches it.
        assert!(gates_bar(&calendar, "2026-12-02T21:01:00Z", minute));
        // A minute and a half reaching back over the close.
        assert!(!gates_bar(
            &calendar,
            "2026-12-02T21:01:00Z",
            Duration::from_secs(90)
        ));
        // The last pre-market minute, stamped at the open, only touches the session.
        assert!(gates_bar(&calendar, OPEN, minute));
        // The first minute of the session.
        assert!(!gates_bar(&calendar, "2026-12-02T14:31:00Z", minute));
        // A pre-market bar ending before the open.
        assert!(gates_bar(&calendar, "2026-12-02T14:29:00Z", minute));
        // A daily bar stamped at the open covers the day before's session.
        assert!(!gates_bar(&calendar, "2026-12-03T14:30:00Z", day));
        // A daily bar stamped at midnight after a Saturday covers no session.
        assert!(gates_bar(&calendar, "2026-12-06T05:00:00Z", day));
        // A period reaching past the start of time covers every session before it.
        assert!(!gates_bar(&calendar, "2026-12-06T05:00:00Z", Duration::MAX));
        // A bar of no length is judged at its instant, the open and the close included.
        assert!(!gates_bar(&calendar, OPEN, Duration::ZERO));
        assert!(!gates_bar(&calendar, CLOSE, Duration::ZERO));
        assert!(gates_bar(&calendar, "2026-12-02T21:01:00Z", Duration::ZERO));
    }

    /// Back-to-back sessions, each a whole UTC day, so every close is the next session's open.
    #[derive(Debug)]
    struct Contiguous(jiff::tz::TimeZone);

    impl SessionCalendar for Contiguous {
        fn zone(&self) -> &jiff::tz::TimeZone {
            &self.0
        }

        fn session_on(&self, date: jiff::civil::Date) -> Result<Option<Session>, CalendarError> {
            let midnight = |date: jiff::civil::Date| {
                self.0
                    .to_timestamp(date.to_datetime(jiff::civil::Time::midnight()))
                    .unwrap()
            };
            Ok(Some(
                Session::new(date, midnight(date), midnight(date.tomorrow().unwrap())).unwrap(),
            ))
        }
    }

    #[test]
    fn a_bar_ending_where_one_session_closes_and_the_next_opens_is_in_the_first() {
        let calendar = Contiguous(jiff::tz::TimeZone::UTC);
        let midnight = at("2026-12-03T00:00:00Z");
        let window = SessionWindow::at(&calendar, midnight).unwrap();
        assert!(matches!(window, SessionWindow::Open { open, .. } if open == midnight));
        let bar = MarketBar::new(Decimal::ONE, Decimal::ONE, Decimal::ONE, Decimal::ONE)
            .with_period(Duration::from_secs(60));
        assert_eq!(gates(&calendar, window, midnight, Some(&bar)), Ok(false));
    }

    #[test]
    fn a_window_closed_since_before_a_bar_began_gates_it_without_asking_the_calendar() {
        // A calendar that cannot answer: only the window decides.
        let window = SessionWindow::Closed {
            from: at("2026-12-02T21:00:00.000000001Z"),
            opens: at("2026-12-03T14:30:00Z"),
        };
        let bar = MarketBar::new(Decimal::ONE, Decimal::ONE, Decimal::ONE, Decimal::ONE)
            .with_period(Duration::from_secs(60));
        let gated = gates(&Unplaceable, window, at("2026-12-02T23:00:00Z"), Some(&bar));
        assert_eq!(gated, Ok(true));
        // A bar reaching back before the window asks it, and fails.
        let long = bar.with_period(Duration::from_secs(3 * 3600));
        assert!(
            gates(
                &Unplaceable,
                window,
                at("2026-12-02T23:00:00Z"),
                Some(&long)
            )
            .is_err()
        );
    }

    #[test]
    fn the_market_observed_at_the_open_is_from_the_session_unless_a_bar_ends_there() {
        let open = at(OPEN);
        let bar = MarketBar::new(Decimal::ONE, Decimal::ONE, Decimal::ONE, Decimal::ONE);
        let minute_bar = bar.with_period(Duration::from_secs(60));
        assert!(observed_since(
            open,
            at("2026-12-02T14:30:01Z"),
            Some(&minute_bar)
        ));
        assert!(!observed_since(open, at("2026-12-02T14:29:59Z"), None));
        assert!(observed_since(open, open, None));
        assert!(observed_since(open, open, Some(&bar)));
        assert!(observed_since(
            open,
            open,
            Some(&bar.with_period(Duration::ZERO))
        ));
        assert!(!observed_since(open, open, Some(&minute_bar)));
    }
}
