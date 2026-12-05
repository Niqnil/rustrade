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
use std::{fmt, sync::Arc};
use tracing::warn;

/// The trading session one instrument keeps, resolved from its [`SessionConfig`] when the venue is
/// built.
#[derive(Clone)]
pub(super) enum SessionRule {
    /// Sessions under `calendar`, with orders handled as `when_closed` says between them.
    Calendar {
        calendar: Arc<dyn SessionCalendar>,
        when_closed: ClosedSessionPolicy,
    },
    /// Trading around the clock: no session calendar, never closed.
    Continuous,
}

impl fmt::Debug for SessionRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Calendar {
                calendar,
                when_closed,
            } => f
                .debug_struct("Calendar")
                .field("calendar", calendar)
                .field("when_closed", when_closed)
                .finish(),
            Self::Continuous => f.write_str("Continuous"),
        }
    }
}

impl SessionRule {
    /// The rule `config` names.
    pub(super) fn of(config: &SessionConfig) -> Self {
        match config.calendar.calendar() {
            Some(calendar) => Self::Calendar {
                calendar,
                when_closed: config.when_closed,
            },
            None => {
                debug_assert!(matches!(config.calendar, SessionCalendarConfig::Continuous));
                Self::Continuous
            }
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
        if self.warned.insert(instrument.clone()) {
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

/// Whether a bar ending at `at` that lasted `period` overlaps a session of `calendar`, given that
/// `at` itself is outside every session.
///
/// # Errors
/// The calendar's [`CalendarError`] if it cannot say.
fn bar_overlaps_session(
    calendar: &dyn SessionCalendar,
    at: Timestamp,
    period: std::time::Duration,
) -> Result<bool, CalendarError> {
    // A period longer than the clock reaches back covers every session before `at`.
    let start = SignedDuration::try_from(period)
        .ok()
        .and_then(|period| at.checked_sub(period).ok())
        .unwrap_or(Timestamp::MIN);
    // `at` is outside every session, so a session overlapping `[start, at]` is one that closed in
    // it: the first close at or after `start` is at or before `at`.
    let Ok(before) = start.checked_sub(SignedDuration::from_nanos(1)) else {
        return Ok(true);
    };
    Ok(calendar.next_close_after(before)? <= at)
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
                .filter(|market| market.time_exchange < open)
                .map(|_| SessionHalt::Unobserved { opened: open }),
        }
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
        let Some(SessionWindow::Closed { .. }) = session_cache.window(instrument, calendar, at)
        else {
            return false;
        };
        match bar {
            None => true,
            Some(MarketBar { period: None, .. }) => false,
            Some(MarketBar {
                period: Some(period),
                ..
            }) => match bar_overlaps_session(calendar, at, *period) {
                Ok(overlaps) => !overlaps,
                Err(error) => {
                    session_cache.warn_once(instrument, at, &error);
                    false
                }
            },
        }
    }

    /// [`session_gates`](Self::session_gates), asked without moving anything: from the cached
    /// window when it covers `at`, else from the calendar, caching nothing and warning of nothing.
    /// The two agree, since both answer from the same calendar.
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
        match (window, bar) {
            (SessionWindow::Open { .. }, _) => false,
            (SessionWindow::Closed { .. }, None) => true,
            (SessionWindow::Closed { .. }, Some(MarketBar { period: None, .. })) => false,
            (
                SessionWindow::Closed { .. },
                Some(MarketBar {
                    period: Some(period),
                    ..
                }),
            ) => !bar_overlaps_session(calendar, at, *period).unwrap_or(true),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::time;
    use rustrade_instrument::{calendar::DailySession, zone};
    use std::time::Duration;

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
    fn a_rule_debugs_as_its_calendar_and_policy() {
        let rule = SessionRule::Calendar {
            calendar: Arc::new(new_york()),
            when_closed: ClosedSessionPolicy::HoldLimits,
        };
        let debugged = format!("{rule:?}");
        assert!(
            debugged.starts_with("Calendar { calendar: DailySession"),
            "{debugged}"
        );
        assert!(
            debugged.ends_with("when_closed: HoldLimits }"),
            "{debugged}"
        );
        assert_eq!(format!("{:?}", SessionRule::Continuous), "Continuous");
    }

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

    #[test]
    fn a_bar_with_a_period_is_in_a_session_if_any_of_it_is() {
        let calendar = new_york();
        let day = Duration::from_secs(86_400);
        let minute = Duration::from_secs(60);
        // A daily bar stamped at midnight New York time after the session.
        assert!(bar_overlaps_session(&calendar, at("2026-12-03T05:00:00Z"), day).unwrap());
        // A minute bar ending a minute after the close covers the close itself.
        assert!(bar_overlaps_session(&calendar, at("2026-12-02T21:01:00Z"), minute).unwrap());
        // One ending two minutes after it does not.
        assert!(!bar_overlaps_session(&calendar, at("2026-12-02T21:02:00Z"), minute).unwrap());
        // A pre-market bar ending before the open.
        assert!(!bar_overlaps_session(&calendar, at("2026-12-02T14:29:00Z"), minute).unwrap());
        // A daily bar stamped at midnight after a Saturday covers no session.
        assert!(!bar_overlaps_session(&calendar, at("2026-12-06T05:00:00Z"), day).unwrap());
        // A period reaching past the start of time covers every session before it.
        assert!(
            bar_overlaps_session(&calendar, at("2026-12-06T05:00:00Z"), Duration::MAX).unwrap()
        );
    }
}
