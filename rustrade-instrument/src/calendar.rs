//! [`SessionCalendar`] answers when a market's trading sessions open and close.
//!
//! A calendar gives the [`Session`] on a trade date ([`session_on`](SessionCalendar::session_on)),
//! and every other answer is built on that one:
//! - the session an instant falls in ([`session_at`](SessionCalendar::session_at));
//! - the first open or close after an instant, which is what a day order's lifetime needs
//!   ([`next_open_after`](SessionCalendar::next_open_after),
//!   [`next_close_after`](SessionCalendar::next_close_after));
//! - the sessions in a range, and the trading time in it, the time spent inside sessions
//!   ([`sessions_between`](SessionCalendar::sessions_between),
//!   [`trading_time_between`](SessionCalendar::trading_time_between));
//! - the next given number of sessions after an instant, for a horizon counted in sessions
//!   ([`sessions_after`](SessionCalendar::sessions_after));
//! - the close of the session on an instant's own date, which is what a rule set before the close
//!   of a given day needs ([`session_close_on`](SessionCalendar::session_close_on)).
//!
//! [`DailySession`] answers from a fixed rule: one open and one close time in a time zone, every
//! weekday, except the market holidays and early closes listed in its [`SessionDates`].

use jiff::{
    SignedDuration, Timestamp,
    civil::{Date, Time, Weekday},
    tz::TimeZone,
};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Ordering,
    collections::BTreeSet,
    fmt::Debug,
    hash::{Hash, Hasher},
};
use thiserror::Error;

/// One trading session: the trade date it belongs to, and the instants it opens and closes.
///
/// The session is half-open, `[open, close)`: it [contains](Self::contains) its open and not its
/// close, so adjacent sessions tile time without counting an instant twice.
///
/// The trade date is the date the schedule assigns the session to, in the calendar's time zone.
/// It is the close's local date, except where a clock change moves the close past local midnight:
/// a session that opens one evening and closes the next day belongs to the day it closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Session {
    date: Date,
    open: Timestamp,
    close: Timestamp,
    closes_early: bool,
}

impl Session {
    /// A regular session on trade date `date`, open from `open` until `close`.
    ///
    /// # Errors
    /// [`SessionError::NotBeforeClose`] if `open` is not before `close`.
    pub fn new(date: Date, open: Timestamp, close: Timestamp) -> Result<Self, SessionError> {
        if open >= close {
            return Err(SessionError::NotBeforeClose { open, close });
        }
        Ok(Self {
            date,
            open,
            close,
            closes_early: false,
        })
    }

    /// This session, marked as closing early: the market's half day.
    #[must_use = "this returns the marked session and leaves `self` unchanged"]
    pub fn closing_early(self) -> Self {
        Self {
            closes_early: true,
            ..self
        }
    }

    /// The trade date.
    pub fn date(&self) -> Date {
        self.date
    }

    /// The instant the session opens, inside it.
    pub fn open(&self) -> Timestamp {
        self.open
    }

    /// The instant the session closes, just past it.
    pub fn close(&self) -> Timestamp {
        self.close
    }

    /// Whether the session closes early.
    pub fn closes_early(&self) -> bool {
        self.closes_early
    }

    /// Whether `instant` is in the session: at or after the open and before the close.
    pub fn contains(&self, instant: Timestamp) -> bool {
        self.open <= instant && instant < self.close
    }

    /// How long the session lasts.
    pub fn duration(&self) -> SignedDuration {
        self.close.duration_since(self.open)
    }

    /// How much of the session lies in `[start, end)`: zero if none does, or if `start` is not
    /// before `end`.
    pub fn overlap(&self, start: Timestamp, end: Timestamp) -> SignedDuration {
        let start = start.max(self.open);
        let end = end.min(self.close);
        if start < end {
            end.duration_since(start)
        } else {
            SignedDuration::ZERO
        }
    }
}

/// Why a [`Session`] was refused.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SessionError {
    /// The open is not before the close.
    #[error("a session opening at {open} must close after it, not at {close}")]
    NotBeforeClose {
        /// The open.
        open: Timestamp,
        /// The close.
        close: Timestamp,
    },
}

/// A market's trading sessions.
///
/// Instants go in and come out in UTC. The trading days and the session times are the
/// implementation's own business, so a fixed daily rule ([`DailySession`]) and an exchange
/// calendar with holidays and early closes answer through the same methods. An implementation
/// gives [`session_on`](Self::session_on) and [`zone`](Self::zone); the other methods are built
/// on them, and may be overridden with a faster equivalent.
///
/// # Contract
/// - [`session_on`](Self::session_on) answers a session whose [`date`](Session::date) is the date
///   asked, opening and closing within the local dates from the day before it to the day after it
///   in [`zone`](Self::zone).
/// - Sessions do not overlap: each closes at or before the next one opens.
/// - No more than [`max_closure_days`](Self::max_closure_days) consecutive dates go without a
///   session, except past the dates the calendar knows, where it answers an error.
///
/// A calendar that knows only a range of dates answers [`CalendarError::OutOfRange`] outside it.
/// - **The day before.** The provided methods also read the date before the first one an answer
///   can lie on, in case a clock change moved that date's session past local midnight. An
///   `OutOfRange` there counts as no session, so the first known date answers; a session dated
///   before the known dates is not seen, even one a clock change moved inside them.
/// - **The day after.** A session can open the evening before its date, so the date after an
///   instant, or after a range's end, is one an answer can lie on. It is read only when it could
///   hold the answer: for an instant, when the instant's own date has no session or the instant is
///   at or after that session's close; for a range, while the last session seen closes before the
///   end. An `OutOfRange` there is answered. On the last known date, an instant before that
///   date's close answers, and one at or after it does not.
///
/// Any other error from these dates is answered.
///
/// The provided methods answer [`CalendarError::Inconsistent`] where they see the first two
/// broken. [`next_open_after`](Self::next_open_after) and
/// [`next_close_after`](Self::next_close_after) answer an instant **strictly after** the one
/// given: at exactly a close, the next session's close. A caller relies on this to step from one
/// close to the next, and may treat an answer not after the instant given as a broken calendar.
///
/// # Cost
/// Each provided method reads [`session_on`](Self::session_on) once per date it looks at: for
/// [`session_at`](Self::session_at), one when the instant is in its own date's session, two when
/// it is before or after that session, and three when its own date has none; for the scans after
/// an instant, the dates from the day before the instant's to the first session that opens (or,
/// for [`next_close_after`](Self::next_close_after), closes) after it; for
/// [`sessions_after`](Self::sessions_after), that scan for the first session, then each date
/// after it once, to the last session's; and for a range, every date in it and up to one either
/// side, however long the range.
pub trait SessionCalendar: Debug + Send + Sync {
    /// The time zone the calendar dates its sessions in.
    fn zone(&self) -> &TimeZone;

    /// The session on trade date `date`, or `None` if that date has none (a weekend or a
    /// holiday).
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say: for example, `date` is outside the dates it
    /// knows ([`CalendarError::out_of_range`]), or its open and close do not form a session
    /// ([`CalendarError::invalid_session`] with [`Session::new`]'s error).
    fn session_on(&self, date: Date) -> Result<Option<Session>, CalendarError>;

    /// The most consecutive dates with no session: how far the scans after an instant look
    /// before answering [`CalendarError::NoSessionWithin`].
    ///
    /// The default, 400, is far longer than any major exchange's closure. A calendar that knows
    /// its own bound may answer it.
    fn max_closure_days(&self) -> u32 {
        400
    }

    /// The session `instant` is in, or `None` between sessions.
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say.
    fn session_at(&self, instant: Timestamp) -> Result<Option<Session>, CalendarError> {
        let date = local_date(self.zone(), instant);
        // A session dated `label` lies within the local dates `label - 1 ..= label + 1`, so one
        // containing `instant` is dated within a day of `instant`'s own date. Sessions do not
        // overlap, so the day before's can contain it only if it is before today's open, and the
        // day after's only if it is at or after today's close.
        let today = checked_session_on(self, date)?;
        let (before, after) = match today {
            Some(session) if session.contains(instant) => return Ok(Some(session)),
            Some(session) => (instant < session.open, instant >= session.close),
            None => (true, true),
        };
        if before
            && let Ok(label) = date.yesterday()
            && let Some(session) = probed_session_on(self, label)?
            && session.contains(instant)
        {
            return Ok(Some(session));
        }
        if after
            && let Ok(label) = date.tomorrow()
            && let Some(session) = checked_session_on(self, label)?
            && session.contains(instant)
        {
            return Ok(Some(session));
        }
        Ok(None)
    }

    /// The first session opening strictly after `after`.
    ///
    /// # Errors
    /// - [`CalendarError::NoSessionWithin`] if none opens within the dates the scan covers: four
    ///   more than [`max_closure_days`](Self::max_closure_days), from the day before `after`'s
    ///   date, the count the error reports.
    /// - Any other [`CalendarError`] if the calendar cannot say.
    fn next_session_after(&self, after: Timestamp) -> Result<Session, CalendarError> {
        first_session_after(self, after, |session| session.open > after)
    }

    /// The first `count` sessions opening strictly after `after`, in order: none if `count` is
    /// zero. For a horizon counted in sessions rather than time, such as a settlement lag or a
    /// holding limit in trading days.
    ///
    /// The first is [`next_session_after`](Self::next_session_after)'s; each later one is the
    /// next session dated after the one before it.
    ///
    /// # Errors
    /// - As [`next_session_after`](Self::next_session_after) for the first session.
    /// - [`CalendarError::NoSessionWithin`] if, after a later session's date, more than
    ///   [`max_closure_days`](Self::max_closure_days) dates in a row have none: its `after` is
    ///   that session's open, and `days` the dates read after its date.
    /// - Any other [`CalendarError`] if the calendar cannot say, such as
    ///   [`CalendarError::OutOfRange`] past the last date it knows.
    ///
    /// On an error, the sessions found before it are not returned.
    fn sessions_after(
        &self,
        after: Timestamp,
        count: usize,
    ) -> Result<Vec<Session>, CalendarError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut previous = self.next_session_after(after)?;
        // Capped: `count` is the caller's, and a huge one must not reserve memory up front.
        let mut sessions = Vec::with_capacity(count.min(MAX_RESERVED_SESSIONS));
        sessions.push(previous);
        let gap_limit = self.max_closure_days().saturating_add(1);
        let mut label = previous.date;
        let mut gap = 0;
        while sessions.len() < count {
            label = label
                .tomorrow()
                .map_err(|_| CalendarError::out_of_range(label))?;
            match checked_session_on(self, label)? {
                Some(session) => {
                    check_follows(Some(previous), &session)?;
                    sessions.push(session);
                    previous = session;
                    gap = 0;
                }
                None => {
                    gap += 1;
                    if gap >= gap_limit {
                        return Err(CalendarError::NoSessionWithin {
                            after: previous.open,
                            days: gap,
                        });
                    }
                }
            }
        }
        Ok(sessions)
    }

    /// The first session open strictly after `after`.
    ///
    /// # Errors
    /// As [`next_session_after`](Self::next_session_after).
    fn next_open_after(&self, after: Timestamp) -> Result<Timestamp, CalendarError> {
        self.next_session_after(after).map(|session| session.open)
    }

    /// The first session close strictly after `after`: the close of the session `after` is in,
    /// or else of the next one.
    ///
    /// # Errors
    /// As [`next_session_after`](Self::next_session_after).
    fn next_close_after(&self, after: Timestamp) -> Result<Timestamp, CalendarError> {
        first_session_after(self, after, |session| session.close > after)
            .map(|session| session.close)
    }

    /// The sessions overlapping `[start, end)`, in order: each one that opens before `end` and
    /// closes after `start`. None if `start` equals `end`.
    ///
    /// # Errors
    /// - [`CalendarError::InvertedRange`] if `start` is after `end`.
    /// - Any other [`CalendarError`] if the calendar cannot say.
    fn sessions_between(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<Session>, CalendarError> {
        if start > end {
            return Err(CalendarError::InvertedRange { start, end });
        }
        let mut sessions = Vec::new();
        for_each_session_between(self, start, end, |session| sessions.push(session))?;
        Ok(sessions)
    }

    /// The trading time from `start` to `end`: how much of `[start, end)` lies inside sessions.
    ///
    /// Antisymmetric: from a later `start` to an earlier `end` it is the negated time from `end`
    /// to `start`. A caller weighting the time between sessions (a night, a weekend) can add its
    /// own share from [`sessions_between`](Self::sessions_between).
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say.
    fn trading_time_between(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<SignedDuration, CalendarError> {
        if start > end {
            return self.trading_time_between(end, start).map(|time| -time);
        }
        let mut time = SignedDuration::ZERO;
        for_each_session_between(self, start, end, |session| {
            time += session.overlap(start, end);
        })?;
        Ok(time)
    }

    /// The close of the session on the date `instant` falls on, in the calendar's own time zone,
    /// or `None` if that date has no session (a weekend or a holiday).
    ///
    /// The close may be before or after `instant`: this answers which day `instant` belongs to,
    /// not what comes next. A calendar whose sessions run past midnight answers the session that
    /// closes on that date.
    ///
    /// The date is `instant`'s own, even when a daylight-saving gap past local midnight moved the
    /// previous date's close onto it, where [`next_close_after`](Self::next_close_after) also
    /// finds that close. Samoa skipped Friday 2011-12-30 whole, so a Friday session closing at
    /// 16:00 closed at 16:00 on Saturday the 31st: at that instant, this answers Saturday's
    /// session (none, on a weekday calendar), not Friday's.
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say: for example, the date is outside the
    /// sessions it knows of.
    fn session_close_on(&self, instant: Timestamp) -> Result<Option<Timestamp>, CalendarError> {
        let session = checked_session_on(self, local_date(self.zone(), instant))?;
        Ok(session.map(|session| session.close))
    }

    /// Whether the session on the date `instant` falls on, in the calendar's own time zone, closes
    /// early: `false` for a regular session and for a date with no session.
    ///
    /// For a rule set at a time of day that a venue moves on its half days, such as a deadline
    /// that is later on a regular day than on an early-close day.
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say, as for
    /// [`session_close_on`](Self::session_close_on).
    fn closes_early_on(&self, instant: Timestamp) -> Result<bool, CalendarError> {
        let session = checked_session_on(self, local_date(self.zone(), instant))?;
        Ok(session.is_some_and(|session| session.closes_early))
    }
}

/// The most sessions [`SessionCalendar::sessions_after`] reserves room for before it reads any:
/// about four years of weekday sessions.
const MAX_RESERVED_SESSIONS: usize = 1024;

/// `calendar`'s session on `date`, refused as inconsistent if it is dated otherwise.
fn checked_session_on<C: SessionCalendar + ?Sized>(
    calendar: &C,
    date: Date,
) -> Result<Option<Session>, CalendarError> {
    let session = calendar.session_on(date)?;
    if let Some(session) = session
        && session.date != date
    {
        return Err(CalendarError::inconsistent(
            date,
            format!(
                "asked for the session on {date}, it answered one on {}",
                session.date
            ),
        ));
    }
    Ok(session)
}

/// `calendar`'s session on `date`, a date read only in case a clock change moved its session
/// across local midnight: no session if the calendar does not know the date.
fn probed_session_on<C: SessionCalendar + ?Sized>(
    calendar: &C,
    date: Date,
) -> Result<Option<Session>, CalendarError> {
    match checked_session_on(calendar, date) {
        Err(CalendarError::OutOfRange { .. }) => Ok(None),
        answer => answer,
    }
}

/// The first of `calendar`'s sessions after `after` that `wanted` accepts, where every session
/// dated two days or more after `after`'s local date is accepted.
fn first_session_after<C: SessionCalendar + ?Sized>(
    calendar: &C,
    after: Timestamp,
    wanted: impl Fn(&Session) -> bool,
) -> Result<Session, CalendarError> {
    // From the day before `after`'s local date: a clock change can move a session's close onto
    // the next local date. Every session dated two days or more after `after`'s date opens and
    // closes after it, and one lies within `max_closure_days + 1` dates of those, so the scan
    // ends within `max_closure_days + 4` dates.
    let date = local_date(calendar.zone(), after);
    let mut label = date.yesterday().unwrap_or(date);
    let days = calendar.max_closure_days().saturating_add(4);
    let mut previous: Option<Session> = None;
    for _ in 0..days {
        let session = if label < date {
            probed_session_on(calendar, label)?
        } else {
            checked_session_on(calendar, label)?
        };
        if let Some(session) = session {
            check_follows(previous, &session)?;
            if wanted(&session) {
                return Ok(session);
            }
            previous = Some(session);
        }
        label = label
            .tomorrow()
            .map_err(|_| CalendarError::out_of_range(label))?;
    }
    Err(CalendarError::NoSessionWithin { after, days })
}

/// Calls `visit` on each of `calendar`'s sessions overlapping `[start, end)`, in order, for a
/// `start` not after `end`.
fn for_each_session_between<C: SessionCalendar + ?Sized>(
    calendar: &C,
    start: Timestamp,
    end: Timestamp,
    mut visit: impl FnMut(Session),
) -> Result<(), CalendarError> {
    if start >= end {
        return Ok(());
    }
    // A session overlapping the range is dated within a day of the range's local dates. The end's
    // own date is read even when `end` is its midnight: that date's session may open the evening
    // before.
    let zone = calendar.zone();
    let start_date = local_date(zone, start);
    let end_date = local_date(zone, end);
    let first = start_date.yesterday().unwrap_or(start_date);
    let last = end_date.tomorrow().unwrap_or(end_date);
    let mut previous: Option<Session> = None;
    let mut label = first;
    loop {
        // Every session still to come opens after the last one seen closes, so none overlaps
        // the range once that close is at or after `end`.
        if previous.is_some_and(|previous| previous.close >= end) {
            return Ok(());
        }
        let session = if label < start_date {
            probed_session_on(calendar, label)?
        } else {
            checked_session_on(calendar, label)?
        };
        if let Some(session) = session {
            check_follows(previous, &session)?;
            if session.open < end && session.close > start {
                visit(session);
            }
            previous = Some(session);
        }
        if label >= last {
            return Ok(());
        }
        label = label
            .tomorrow()
            .map_err(|_| CalendarError::out_of_range(label))?;
    }
}

/// Refuses as inconsistent a `session` that opens before `previous`, the session before it,
/// closes.
fn check_follows(previous: Option<Session>, session: &Session) -> Result<(), CalendarError> {
    match previous {
        Some(previous) if previous.close > session.open => Err(CalendarError::inconsistent(
            session.date,
            format!(
                "the session on {} closes at {}, after the next opens at {}",
                previous.date, previous.close, session.open
            ),
        )),
        _ => Ok(()),
    }
}

/// Why a [`SessionCalendar`] could not answer.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CalendarError {
    /// The calendar knows no session on `date`: the date is past the sessions it knows of, or
    /// its session's open or close is outside [`Timestamp`]'s range.
    #[error("no session is known on {date}")]
    #[non_exhaustive]
    OutOfRange {
        /// The date.
        date: Date,
    },
    /// No session opens, or closes, within `days` dates of `after`.
    #[error("no session within {days} days of {after}")]
    #[non_exhaustive]
    NoSessionWithin {
        /// The instant the scan ran from: the one the calendar was asked from, or, for a session
        /// after the first in [`SessionCalendar::sessions_after`], the open of the last session
        /// found.
        after: Timestamp,
        /// How many dates were looked at from there: for
        /// [`SessionCalendar::sessions_after`]'s later sessions, the dates after the last session
        /// found's date.
        days: u32,
    },
    /// A range was asked for whose start is after its end.
    #[error("the range from {start} to {end} starts after it ends")]
    #[non_exhaustive]
    InvertedRange {
        /// The start.
        start: Timestamp,
        /// The end.
        end: Timestamp,
    },
    /// The session on `date` could not be formed: a clock change put its open at or after its
    /// close.
    #[error("the session on {date} is invalid")]
    #[non_exhaustive]
    InvalidSession {
        /// The trade date.
        date: Date,
        /// Why.
        source: SessionError,
    },
    /// The calendar broke its contract around `date`: a session dated other than asked, or two
    /// sessions overlapping.
    #[error("the session calendar is inconsistent on {date}: {reason}")]
    #[non_exhaustive]
    Inconsistent {
        /// The date.
        date: Date,
        /// What was seen, for a log.
        reason: String,
    },
    /// The calendar could not be consulted, for example because the source it reads from
    /// failed.
    #[error("the session calendar is unavailable: {reason}")]
    #[non_exhaustive]
    Unavailable {
        /// What went wrong, for a log.
        reason: String,
    },
}

impl CalendarError {
    /// [`CalendarError::OutOfRange`].
    pub fn out_of_range(date: Date) -> Self {
        Self::OutOfRange { date }
    }

    /// [`CalendarError::InvalidSession`].
    pub fn invalid_session(date: Date, source: SessionError) -> Self {
        Self::InvalidSession { date, source }
    }

    /// [`CalendarError::Inconsistent`].
    pub fn inconsistent(date: Date, reason: impl Into<String>) -> Self {
        Self::Inconsistent {
            date,
            reason: reason.into(),
        }
    }

    /// [`CalendarError::Unavailable`].
    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self::Unavailable {
            reason: reason.into(),
        }
    }
}

/// A market's holidays and early-close days, by local date.
///
/// One list serves every class of instrument trading on the market: options that close at 16:00
/// and options that close at 16:15 keep the same holidays and close early on the same days, each
/// at its own early-close time. So the dates are kept apart from the close times, and one
/// `SessionDates` is given to the [`DailySession`] of each class
/// ([`DailySession::with_dates`]).
///
/// The dates are the user's to supply: none are built in, since an exchange sets its holidays a
/// year or so ahead and may add one at short notice.
///
/// ```
/// use jiff::civil::date;
/// use rustrade_instrument::calendar::SessionDates;
///
/// let date = |m, d| date(2026, m, d);
/// // Thanksgiving, then the half day after it and Christmas Eve.
/// let dates = SessionDates::new([date(11, 26)], [date(11, 27), date(12, 24)]).unwrap();
/// assert!(dates.holidays().contains(&date(11, 26)));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(try_from = "SessionDatesRepr", into = "SessionDatesRepr")]
pub struct SessionDates {
    holidays: BTreeSet<Date>,
    early_closes: BTreeSet<Date>,
}

impl SessionDates {
    /// These holidays and early-close days.
    ///
    /// # Errors
    /// - [`SessionDatesError::Weekend`] for a date on a Saturday or a Sunday, which has no session
    ///   to close or close early.
    /// - [`SessionDatesError::HolidayAndEarlyClose`] for a date in both lists.
    pub fn new(
        holidays: impl IntoIterator<Item = Date>,
        early_closes: impl IntoIterator<Item = Date>,
    ) -> Result<Self, SessionDatesError> {
        let holidays = holidays.into_iter().collect::<BTreeSet<_>>();
        let early_closes = early_closes.into_iter().collect::<BTreeSet<_>>();
        if let Some(&date) = holidays
            .iter()
            .chain(&early_closes)
            .find(|date| is_weekend(**date))
        {
            return Err(SessionDatesError::Weekend { date });
        }
        if let Some(&date) = holidays.intersection(&early_closes).next() {
            return Err(SessionDatesError::HolidayAndEarlyClose { date });
        }
        Ok(Self {
            holidays,
            early_closes,
        })
    }

    /// The days the market does not open.
    pub fn holidays(&self) -> &BTreeSet<Date> {
        &self.holidays
    }

    /// The days the market closes early.
    pub fn early_closes(&self) -> &BTreeSet<Date> {
        &self.early_closes
    }
}

/// [`SessionDates`]' serialised form, validated on the way in.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SessionDatesRepr {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    holidays: BTreeSet<Date>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    early_closes: BTreeSet<Date>,
}

impl TryFrom<SessionDatesRepr> for SessionDates {
    type Error = SessionDatesError;

    fn try_from(repr: SessionDatesRepr) -> Result<Self, Self::Error> {
        Self::new(repr.holidays, repr.early_closes)
    }
}

impl From<SessionDates> for SessionDatesRepr {
    fn from(dates: SessionDates) -> Self {
        let SessionDates {
            holidays,
            early_closes,
        } = dates;
        Self {
            holidays,
            early_closes,
        }
    }
}

/// Why a [`SessionDates`] was refused.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SessionDatesError {
    /// `date` is a Saturday or a Sunday.
    #[error("{date} is a weekend day, which has no session")]
    Weekend {
        /// The date.
        date: Date,
    },
    /// `date` is listed as both a holiday and an early close.
    #[error("{date} is listed as both a holiday and an early close")]
    HolidayAndEarlyClose {
        /// The date.
        date: Date,
    },
}

/// A session from one local open time to one local close time, every weekday by the date in
/// `zone`, except the days its [`SessionDates`] list: no session on a holiday, and an early close
/// on an early-close day.
///
/// A fixed rule, not an exchange's own calendar: the holidays and early closes are what the user
/// lists ([`with_dates`](Self::with_dates)), and with none listed it answers a session on every
/// weekday, a market holiday included, and the regular close on a half day. An early close moves
/// the close only; the session still opens at its open time.
///
/// **Across midnight.** An open time later than the close time opens the session on the evening
/// before its trade date, as a futures session opening at 18:00 and closing at 17:00 does. The
/// session belongs to the date it closes on: Monday's session opens on Sunday evening, a holiday
/// removes the whole session, the evening before it included, and a weekend date has none.
///
/// `zone` is an IANA zone, so the session moves with daylight saving: 16:00 in `America/New_York`
/// is 20:00 UTC in summer and 21:00 UTC in winter. An open or close falling in a daylight-saving
/// gap or overlap is placed as [`instant_at_local`] places it; a date where that puts the open at
/// or after the close answers [`CalendarError::InvalidSession`].
///
/// Two rules are equal when their times, dates and zone names are: zones are compared by their
/// IANA name (an alias by its primary name, so `US/Eastern` equals `America/New_York`), and a
/// fixed offset by its offset. A zone with neither, such as a POSIX rule, equals any other such
/// zone here; such a rule also cannot be serialised, which writes the zone's IANA name.
///
/// ```
/// use jiff::{
///     SignedDuration,
///     civil::{date, time},
///     tz::Offset,
/// };
/// use rustrade_instrument::{
///     calendar::{DailySession, SessionCalendar, SessionDates},
///     zone,
/// };
///
/// let utc = |d, h, m| Offset::UTC.to_timestamp(date(2026, 11, d).at(h, m, 0, 0)).unwrap();
/// let session =
///     DailySession::new(time(9, 30, 0, 0), time(16, 0, 0, 0), zone::new_york().clone()).unwrap();
/// // Friday 2026-11-13 after the close: the next open and close are Monday's.
/// assert_eq!(session.next_open_after(utc(13, 22, 0)), Ok(utc(16, 14, 30)));
/// assert_eq!(session.next_close_after(utc(13, 22, 0)), Ok(utc(16, 21, 0)));
/// // From Friday noon to Monday noon (New York time), the market trades for 6 h 30 m:
/// // 12:00–16:00 on Friday and 09:30–12:00 on Monday.
/// assert_eq!(
///     session.trading_time_between(utc(13, 17, 0), utc(16, 17, 0)),
///     Ok(SignedDuration::from_mins(390))
/// );
///
/// // Thanksgiving is a holiday and the day after it closes at 13:00.
/// let date = |d| date(2026, 11, d);
/// let session = session
///     .with_dates(
///         SessionDates::new([date(26)], [date(27)]).unwrap(),
///         Some(time(13, 0, 0, 0)),
///     )
///     .unwrap();
/// // After Wednesday's close, the next close is Friday's early one, 13:00 EST.
/// assert_eq!(session.next_close_after(utc(25, 22, 0)), Ok(utc(27, 18, 0)));
/// assert_eq!(session.session_on(date(26)), Ok(None));
/// assert!(session.session_on(date(27)).unwrap().unwrap().closes_early());
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "DailySessionRepr", into = "DailySessionRepr")]
pub struct DailySession {
    open: Time,
    close: Time,
    zone: TimeZone,
    early_close: Option<Time>,
    dates: SessionDates,
}

impl DailySession {
    /// A session opening at local time `open` and closing at local time `close` in `zone`, every
    /// weekday, with no holidays and no early closes. An `open` later than `close` opens on the
    /// evening before.
    ///
    /// # Errors
    /// [`DailySessionError::ZeroLengthSession`] if `open` equals `close`.
    pub fn new(open: Time, close: Time, zone: TimeZone) -> Result<Self, DailySessionError> {
        if open == close {
            return Err(DailySessionError::ZeroLengthSession { time: open });
        }
        Ok(Self {
            open,
            close,
            zone,
            early_close: None,
            dates: SessionDates::default(),
        })
    }

    /// This rule, with no session on the holidays of `dates` and a close at local time
    /// `early_close` on its early-close days, replacing any dates and early close it had.
    ///
    /// `early_close` may be `None` only if `dates` lists no early-close day. One set with no
    /// early-close day to use it is kept, so a class keeps its early-close time in a year with no
    /// half day listed; such a rule answers as one without it but is not equal to it.
    ///
    /// # Errors
    /// - [`DailySessionError::EarlyCloseMissing`] if `dates` lists an early-close day and
    ///   `early_close` is `None`.
    /// - [`DailySessionError::EarlyCloseNotBeforeClose`] if `early_close` is not before the
    ///   regular close.
    /// - [`DailySessionError::EarlyCloseNotAfterOpen`] if the session opens and closes on the
    ///   same day and `early_close` is not after the open.
    pub fn with_dates(
        self,
        dates: SessionDates,
        early_close: Option<Time>,
    ) -> Result<Self, DailySessionError> {
        match early_close {
            None if !dates.early_closes.is_empty() => Err(DailySessionError::EarlyCloseMissing),
            Some(early_close) if early_close >= self.close => {
                Err(DailySessionError::EarlyCloseNotBeforeClose {
                    early_close,
                    close: self.close,
                })
            }
            Some(early_close) if !self.crosses_midnight() && early_close <= self.open => {
                Err(DailySessionError::EarlyCloseNotAfterOpen {
                    early_close,
                    open: self.open,
                })
            }
            _ => Ok(Self {
                early_close,
                dates,
                ..self
            }),
        }
    }

    /// The local time of day of the open.
    pub fn open(&self) -> Time {
        self.open
    }

    /// The local time of day of the regular close.
    pub fn close(&self) -> Time {
        self.close
    }

    /// The zone the times are in.
    pub fn zone(&self) -> &TimeZone {
        &self.zone
    }

    /// The local time of day of the close on an early-close day, if one is set.
    pub fn early_close(&self) -> Option<Time> {
        self.early_close
    }

    /// The holidays and early-close days.
    pub fn dates(&self) -> &SessionDates {
        &self.dates
    }

    /// Whether the session opens on the evening before its trade date: its open time is later
    /// than its close time.
    pub fn crosses_midnight(&self) -> bool {
        self.open > self.close
    }

    /// The local time of day of the session's close on local `date`, or `None` if `date` has no
    /// session.
    fn close_time_on(&self, date: Date) -> Option<Time> {
        if is_weekend(date) || self.dates.holidays.contains(&date) {
            None
        } else if self.dates.early_closes.contains(&date) {
            match self.early_close {
                Some(early_close) => Some(early_close),
                None => unreachable!("with_dates refuses early-close days without an early close"),
            }
        } else {
            Some(self.close)
        }
    }
}

/// What a [`DailySession`] compares and hashes its zone by: the zone's IANA name, then its offset
/// if it is fixed. [`TimeZone`] has no order or hash of its own.
fn zone_key(zone: &TimeZone) -> (Option<&str>, Option<i32>) {
    (
        crate::zone::name(zone),
        zone.to_fixed_offset().ok().map(|offset| offset.seconds()),
    )
}

impl PartialEq for DailySession {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for DailySession {}

impl Hash for DailySession {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.close.hash(state);
        self.open.hash(state);
        zone_key(&self.zone).hash(state);
        self.early_close.hash(state);
        self.dates.hash(state);
    }
}

/// Ordered by close time, then by open time, then by zone name, then by early close and dates.
impl Ord for DailySession {
    fn cmp(&self, other: &Self) -> Ordering {
        self.close
            .cmp(&other.close)
            .then_with(|| self.open.cmp(&other.open))
            .then_with(|| zone_key(&self.zone).cmp(&zone_key(&other.zone)))
            .then_with(|| self.early_close.cmp(&other.early_close))
            .then_with(|| self.dates.cmp(&other.dates))
    }
}

impl PartialOrd for DailySession {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl SessionCalendar for DailySession {
    fn zone(&self) -> &TimeZone {
        &self.zone
    }

    fn session_on(&self, date: Date) -> Result<Option<Session>, CalendarError> {
        let Some(close_time) = self.close_time_on(date) else {
            return Ok(None);
        };
        let open_date = if self.crosses_midnight() {
            date.yesterday()
                .map_err(|_| CalendarError::out_of_range(date))?
        } else {
            date
        };
        let instant = |date, time| {
            instant_at_local(&self.zone, date, time).ok_or(CalendarError::out_of_range(date))
        };
        let open = instant(open_date, self.open)?;
        let close = instant(date, close_time)?;
        let session = Session::new(date, open, close)
            .map_err(|source| CalendarError::invalid_session(date, source))?;
        Ok(Some(if self.dates.early_closes.contains(&date) {
            session.closing_early()
        } else {
            session
        }))
    }

    fn max_closure_days(&self) -> u32 {
        // Within `holidays + 1` weeks there are at least `5 * weeks` weekdays, more than the
        // holidays can take.
        u32::try_from(self.dates.holidays.len())
            .unwrap_or(u32::MAX)
            .saturating_add(1)
            .saturating_mul(7)
    }
}

/// [`DailySession`]'s serialised form, validated on the way in.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DailySessionRepr {
    open: Time,
    close: Time,
    #[serde(with = "crate::zone::serde_name")]
    zone: TimeZone,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    early_close: Option<Time>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    holidays: BTreeSet<Date>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    early_closes: BTreeSet<Date>,
}

impl TryFrom<DailySessionRepr> for DailySession {
    type Error = DailySessionError;

    fn try_from(repr: DailySessionRepr) -> Result<Self, Self::Error> {
        let DailySessionRepr {
            open,
            close,
            zone,
            early_close,
            holidays,
            early_closes,
        } = repr;
        let dates = SessionDates::new(holidays, early_closes)?;
        Self::new(open, close, zone)?.with_dates(dates, early_close)
    }
}

impl From<DailySession> for DailySessionRepr {
    fn from(session: DailySession) -> Self {
        let DailySession {
            open,
            close,
            zone,
            early_close,
            dates:
                SessionDates {
                    holidays,
                    early_closes,
                },
        } = session;
        Self {
            open,
            close,
            zone,
            early_close,
            holidays,
            early_closes,
        }
    }
}

/// Why a [`DailySession`] was refused.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DailySessionError {
    /// The open and the close are the same time of day.
    #[error("the session opens and closes at {time}")]
    ZeroLengthSession {
        /// The time.
        time: Time,
    },
    /// Early-close days are listed, but no early-close time.
    #[error("early-close days are listed, but no early-close time")]
    EarlyCloseMissing,
    /// The early close is not before the regular close.
    #[error("the early close {early_close} is not before the regular close {close}")]
    EarlyCloseNotBeforeClose {
        /// The early-close time.
        early_close: Time,
        /// The regular close time.
        close: Time,
    },
    /// The early close is not after the open of a session that opens and closes on the same day.
    #[error("the early close {early_close} is not after the open {open}")]
    EarlyCloseNotAfterOpen {
        /// The early-close time.
        early_close: Time,
        /// The open time.
        open: Time,
    },
    /// The dates were refused.
    #[error(transparent)]
    Dates(#[from] SessionDatesError),
}

/// The local date of `instant` in `zone`. Every [`Timestamp`] has one: its range leaves room for
/// any offset.
fn local_date(zone: &TimeZone, instant: Timestamp) -> Date {
    zone.to_datetime(instant).date()
}

/// Whether `date` is a Saturday or a Sunday.
fn is_weekend(date: Date) -> bool {
    matches!(date.weekday(), Weekday::Saturday | Weekday::Sunday)
}

/// The instant at local `time` on local `date` in `zone`.
///
/// Most local times name exactly one instant. Around a change of UTC offset, some name two or
/// none, and those are resolved by the rule calendars commonly use for a single time:
/// - **Overlap** (clocks go back, so the local time happens twice): the earlier instant.
/// - **Gap** (clocks go forward, or a zone skips a whole day, so the local time never happens):
///   the local time read with the offset in force *before* the gap. The result lands after the
///   gap, moved forward by the gap's length: 02:30 on a day New York goes from 02:00 EST to
///   03:00 EDT is 03:30 EDT.
///
/// So a daily time keeps its distance from the instants on either side, and a time at the very
/// start of a gap (a skipped midnight) becomes the first instant after it. The mapping is neither
/// one to one nor in order across a gap: 02:30 and 03:30 that day name the same instant, and
/// 02:59 comes out after 03:00. A gap that runs past local midnight moves the time onto the next
/// local date, and when a zone skips a whole day two dates map to the same instant: Samoa skipped
/// 2011-12-30, so 16:00 that day is 16:00 on the 31st. A caller that steps through dates and asks
/// for the next instant strictly after the last one sees it once.
///
/// This is the rule RFC 5545 (iCalendar) calls compatible.
///
/// `None` only if the instant is outside [`Timestamp`]'s range.
pub fn instant_at_local(zone: &TimeZone, date: Date, time: Time) -> Option<Timestamp> {
    zone.to_ambiguous_timestamp(date.to_datetime(time))
        .compatible()
        .ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::zone;
    use jiff::{SignedDuration, ToSpan, civil};

    fn utc(y: i16, m: i8, d: i8, h: i8, min: i8, s: i8) -> Timestamp {
        TimeZone::UTC
            .to_timestamp(civil::date(y, m, d).at(h, min, s, 0))
            .unwrap()
    }

    fn at(h: i8, m: i8) -> Time {
        civil::time(h, m, 0, 0)
    }

    fn new_york() -> TimeZone {
        zone::new_york().clone()
    }

    fn london() -> TimeZone {
        zone::get("Europe/London").unwrap()
    }

    fn apia() -> TimeZone {
        zone::get("Pacific/Apia").unwrap()
    }

    /// 14 hours ahead of UTC, the furthest any zone is.
    fn gmt_minus_14() -> TimeZone {
        zone::get("Etc/GMT-14").unwrap()
    }

    fn new_york_close() -> DailySession {
        DailySession::new(at(9, 30), at(16, 0), new_york()).unwrap()
    }

    #[test]
    fn the_close_is_the_same_days_before_it_and_the_next_weekdays_from_it_on() {
        let close = new_york_close();
        // Tuesday 2026-11-10, 16:00 EST = 21:00 UTC.
        let tuesday = utc(2026, 11, 10, 21, 0, 0);

        assert_eq!(
            close.next_close_after(utc(2026, 11, 10, 14, 0, 0)),
            Ok(tuesday)
        );
        assert_eq!(
            close.next_close_after(tuesday - SignedDuration::from_nanos(1)),
            Ok(tuesday)
        );
        // Strictly after: at exactly the close, the next day's.
        assert_eq!(
            close.next_close_after(tuesday),
            Ok(utc(2026, 11, 11, 21, 0, 0))
        );
        // Before the open counts as the same day.
        assert_eq!(
            close.next_close_after(utc(2026, 11, 10, 9, 0, 0)),
            Ok(tuesday)
        );
    }

    #[test]
    fn a_weekend_answers_mondays_close() {
        let close = new_york_close();
        let monday = Ok(utc(2026, 11, 16, 21, 0, 0));

        // Friday after the close, Saturday, Sunday.
        assert_eq!(close.next_close_after(utc(2026, 11, 13, 21, 0, 0)), monday);
        assert_eq!(close.next_close_after(utc(2026, 11, 14, 12, 0, 0)), monday);
        assert_eq!(
            close.next_close_after(utc(2026, 11, 15, 23, 59, 59)),
            monday
        );
    }

    #[test]
    fn the_weekday_is_the_local_one_not_utcs() {
        let close = new_york_close();
        // Saturday 01:00 UTC is still Friday 20:00 in New York, after Friday's close: the next
        // close is Monday's, not Saturday's (UTC) nor a skipped Friday.
        assert_eq!(
            close.next_close_after(utc(2026, 11, 14, 1, 0, 0)),
            Ok(utc(2026, 11, 16, 21, 0, 0))
        );
        // Friday 23:00 UTC in Tokyo is already Saturday 08:00 there: the next close is Monday.
        let tokyo =
            DailySession::new(at(9, 0), at(15, 0), zone::get("Asia/Tokyo").unwrap()).unwrap();
        assert_eq!(
            tokyo.next_close_after(utc(2026, 11, 13, 23, 0, 0)),
            Ok(utc(2026, 11, 16, 6, 0, 0))
        );
    }

    #[test]
    fn the_close_moves_with_daylight_saving() {
        let close = new_york_close();
        // US DST ends Sunday 2026-11-01: Friday 2026-10-30 closes at 20:00 UTC (EDT), Monday
        // 2026-11-02 at 21:00 UTC (EST).
        assert_eq!(
            close.next_close_after(utc(2026, 10, 30, 12, 0, 0)),
            Ok(utc(2026, 10, 30, 20, 0, 0))
        );
        assert_eq!(
            close.next_close_after(utc(2026, 10, 30, 20, 0, 0)),
            Ok(utc(2026, 11, 2, 21, 0, 0))
        );
        // US DST starts Sunday 2027-03-14: Friday 21:00 UTC, Monday 20:00 UTC.
        assert_eq!(
            close.next_close_after(utc(2027, 3, 12, 12, 0, 0)),
            Ok(utc(2027, 3, 12, 21, 0, 0))
        );
        assert_eq!(
            close.next_close_after(utc(2027, 3, 12, 21, 0, 0)),
            Ok(utc(2027, 3, 15, 20, 0, 0))
        );
    }

    #[test]
    fn a_close_in_a_gap_moves_forward_by_the_gap_and_one_in_an_overlap_is_the_first() {
        // London springs forward on Sunday 2027-03-28 at 01:00 GMT to 02:00 BST, so 01:30 does
        // not exist that day; it falls back on Sunday 2026-10-25 at 02:00 BST to 01:00 GMT, so
        // 01:30 happens twice. A weekday rule never lands on those Sundays, so the helper is
        // checked directly.
        let gap = civil::date(2027, 3, 28);
        assert_eq!(
            instant_at_local(&london(), gap, at(1, 30)),
            Some(utc(2027, 3, 28, 1, 30, 0)),
            "01:30 read in GMT, the offset before the gap: 02:30 BST"
        );
        assert_eq!(
            instant_at_local(&london(), gap, at(1, 0)),
            Some(utc(2027, 3, 28, 1, 0, 0)),
            "the gap's first minute is the first instant after it: 02:00 BST"
        );
        let overlap = civil::date(2026, 10, 25);
        assert_eq!(
            instant_at_local(&london(), overlap, at(1, 30)),
            Some(utc(2026, 10, 25, 0, 30, 0)),
            "01:30 BST, the first of the two"
        );
        // An ordinary local time is placed exactly.
        assert_eq!(
            instant_at_local(&london(), overlap, at(16, 30)),
            Some(utc(2026, 10, 25, 16, 30, 0))
        );
        // Samoa moved across the date line by skipping Friday 2011-12-30 whole: from midnight
        // that day, the first local time that exists is a full day later, 00:00 +14:00 on the
        // 31st.
        let skipped = civil::date(2011, 12, 30);
        assert_eq!(
            instant_at_local(&apia(), skipped, at(0, 0)),
            Some(utc(2011, 12, 30, 10, 0, 0)),
            "a gap a whole day wide is still stepped past"
        );
    }

    /// Every local time of a spring-forward day, a second apart around the gap: one in the gap
    /// lands an hour later on the clock, so on the same instant as the time an hour after it,
    /// and every other is placed exactly.
    #[test]
    fn every_local_time_on_a_spring_forward_day_is_placed_by_the_rule() {
        for (zone, date, gap_start) in [
            (new_york(), civil::date(2026, 3, 8), at(2, 0)),
            (london(), civil::date(2027, 3, 28), at(1, 0)),
        ] {
            let gap_end = gap_start + SignedDuration::from_hours(1);
            let mut time = gap_start - SignedDuration::from_mins(5);
            while time < gap_end + SignedDuration::from_mins(5) {
                let instant = instant_at_local(&zone, date, time).unwrap();
                let shown = zone.to_datetime(instant);
                let expected = if (gap_start..gap_end).contains(&time) {
                    date.to_datetime(time) + SignedDuration::from_hours(1)
                } else {
                    date.to_datetime(time)
                };
                assert_eq!(shown, expected, "{zone:?} {date} {time}");
                if (gap_start..gap_end).contains(&time) {
                    assert_eq!(
                        Some(instant),
                        instant_at_local(&zone, date, time + SignedDuration::from_hours(1)),
                        "{zone:?} {date} {time}"
                    );
                }
                time += SignedDuration::from_secs(1);
            }
        }
    }

    /// Every local time of a fall-back day, a second apart around the overlap: one in the
    /// overlap is taken the first time, in the offset before the change, and every other is
    /// placed exactly.
    #[test]
    fn every_local_time_on_a_fall_back_day_is_placed_by_the_rule() {
        for (zone, date, overlap_start) in [
            (new_york(), civil::date(2026, 11, 1), at(1, 0)),
            (london(), civil::date(2026, 10, 25), at(1, 0)),
        ] {
            let overlap_end = overlap_start + SignedDuration::from_hours(1);
            let mut time = overlap_start - SignedDuration::from_mins(5);
            while time < overlap_end + SignedDuration::from_mins(5) {
                let instant = instant_at_local(&zone, date, time).unwrap();
                assert_eq!(
                    zone.to_datetime(instant),
                    date.to_datetime(time),
                    "{zone:?} {date} {time}"
                );
                if (overlap_start..overlap_end).contains(&time) {
                    // The second occurrence is an hour later, so the first is the earlier one.
                    let second = instant + SignedDuration::from_hours(1);
                    assert_eq!(
                        zone.to_datetime(second),
                        date.to_datetime(time),
                        "{zone:?} {date} {time}"
                    );
                }
                time += SignedDuration::from_secs(1);
            }
        }
    }

    #[test]
    fn a_time_with_seconds_in_a_gap_keeps_them() {
        // 02:59:59.5 EST on 2026-03-08 is 07:59:59.5 UTC, 03:59:59.5 EDT.
        let date = civil::date(2026, 3, 8);
        let time = civil::time(2, 59, 59, 500_000_000);
        assert_eq!(
            instant_at_local(&new_york(), date, time),
            Some(utc(2026, 3, 8, 7, 59, 59) + SignedDuration::from_millis(500))
        );
    }

    /// Samoa skipped Friday 2011-12-30, so that day's 16:00 is 16:00 on Saturday the 31st. The
    /// weekday close of the skipped Friday still happens once, at that instant, between
    /// Thursday's and Monday's.
    #[test]
    fn a_skipped_weekday_closes_once_after_the_skip() {
        let apia = apia();
        let skipped = civil::date(2011, 12, 30);
        let saturday = civil::date(2011, 12, 31);
        assert_eq!(
            instant_at_local(&apia, skipped, at(16, 0)),
            instant_at_local(&apia, saturday, at(16, 0))
        );

        let close = DailySession::new(at(9, 0), at(16, 0), apia.clone()).unwrap();
        let thursday = utc(2011, 12, 30, 2, 0, 0); // 16:00 -10:00 on the 29th
        let friday = utc(2011, 12, 31, 2, 0, 0); // 16:00 +14:00 on the 31st
        let monday = utc(2012, 1, 2, 2, 0, 0);
        assert_eq!(
            close.next_close_after(thursday - SignedDuration::from_hours(1)),
            Ok(thursday)
        );
        assert_eq!(close.next_close_after(thursday), Ok(friday));
        assert_eq!(close.next_close_after(friday), Ok(monday));
    }

    /// A London close at 16:30 is 15:30 UTC in summer and 16:30 UTC in winter, moving on the UK's
    /// dates (the last Sundays of March and October), not the US's.
    #[test]
    fn a_london_close_moves_with_the_uk_clock_change() {
        let close = DailySession::new(at(9, 0), at(16, 30), london()).unwrap();
        // Friday 2026-10-23 (BST), then Monday 2026-10-26 (GMT, after Sunday's change).
        assert_eq!(
            close.next_close_after(utc(2026, 10, 23, 12, 0, 0)),
            Ok(utc(2026, 10, 23, 15, 30, 0))
        );
        assert_eq!(
            close.next_close_after(utc(2026, 10, 23, 15, 30, 0)),
            Ok(utc(2026, 10, 26, 16, 30, 0))
        );
        // Friday 2027-03-26 (GMT), then Monday 2027-03-29 (BST).
        assert_eq!(
            close.next_close_after(utc(2027, 3, 26, 12, 0, 0)),
            Ok(utc(2027, 3, 26, 16, 30, 0))
        );
        assert_eq!(
            close.next_close_after(utc(2027, 3, 26, 16, 30, 0)),
            Ok(utc(2027, 3, 29, 15, 30, 0))
        );
    }

    #[test]
    fn every_answer_is_the_first_weekday_close_after_the_instant() {
        let close = new_york_close();
        let mut after = utc(2026, 10, 25, 0, 0, 0);
        let end = utc(2027, 3, 31, 0, 0, 0);
        while after < end {
            let answer = close.next_close_after(after).unwrap();
            let local = new_york().to_datetime(answer);
            assert!(answer > after, "{after} -> {answer}");
            assert_eq!(local.time(), at(16, 0), "{after} -> {answer}");
            assert!(
                !matches!(local.weekday(), Weekday::Saturday | Weekday::Sunday),
                "{after} -> {answer}"
            );
            // No weekday close lies strictly between: the answer's own local date's previous
            // weekday close is not after `after`.
            let mut previous = local.date().yesterday().unwrap();
            while matches!(previous.weekday(), Weekday::Saturday | Weekday::Sunday) {
                previous = previous.yesterday().unwrap();
            }
            let previous_close = instant_at_local(&new_york(), previous, at(16, 0)).unwrap();
            assert!(
                previous_close <= after,
                "{after} -> {answer} skips {previous_close}"
            );
            after += SignedDuration::from_mins(97);
        }
    }

    #[test]
    fn the_last_representable_date_is_out_of_range_not_a_panic() {
        let close = DailySession::new(at(9, 0), at(16, 0), TimeZone::UTC).unwrap();
        assert_eq!(
            close.next_close_after(Timestamp::MAX),
            Err(CalendarError::out_of_range(date(9999, 12, 31)))
        );
    }

    #[test]
    fn a_daily_session_round_trips_through_json_and_orders_by_close_open_then_zone() {
        let close = new_york_close();
        let json = serde_json::to_string(&close).unwrap();
        assert_eq!(
            json,
            r#"{"open":"09:30:00","close":"16:00:00","zone":"America/New_York"}"#
        );
        assert_eq!(serde_json::from_str::<DailySession>(&json).unwrap(), close);

        let london = DailySession::new(at(9, 30), at(16, 0), london()).unwrap();
        assert!(london > close, "Europe/London sorts after America/New_York");
        assert!(DailySession::new(at(10, 0), at(15, 0), self::london()).unwrap() < close);
        let earlier_open = DailySession::new(at(9, 0), at(16, 0), self::london()).unwrap();
        assert!(earlier_open < close, "the open sorts before the zone");
        assert_eq!(close.cmp(&close), Ordering::Equal);
        assert_eq!(
            (london.open(), london.close(), london.zone()),
            (at(9, 30), at(16, 0), &self::london())
        );
    }

    fn date(y: i16, m: i8, d: i8) -> Date {
        civil::date(y, m, d)
    }

    /// New York at 16:00, with Thanksgiving 2026 (Thursday 11-26) a holiday and the day after it
    /// closing at 13:00.
    fn thanksgiving_close() -> DailySession {
        new_york_close()
            .with_dates(
                SessionDates::new([date(2026, 11, 26)], [date(2026, 11, 27)]).unwrap(),
                Some(at(13, 0)),
            )
            .unwrap()
    }

    #[test]
    fn a_holiday_is_skipped_and_an_early_close_day_closes_early() {
        let close = thanksgiving_close();

        // After Wednesday's close: no session Thursday, Friday closes at 13:00 EST = 18:00 UTC.
        assert_eq!(
            close.next_close_after(utc(2026, 11, 25, 21, 0, 0)),
            Ok(utc(2026, 11, 27, 18, 0, 0))
        );
        // During the holiday: the same.
        assert_eq!(
            close.next_close_after(utc(2026, 11, 26, 15, 0, 0)),
            Ok(utc(2026, 11, 27, 18, 0, 0))
        );
        // Friday after the early close but before the regular one: Monday's regular close.
        assert_eq!(
            close.next_close_after(utc(2026, 11, 27, 19, 0, 0)),
            Ok(utc(2026, 11, 30, 21, 0, 0))
        );
        // Days the dates do not list keep the regular close.
        assert_eq!(
            close.next_close_after(utc(2026, 11, 24, 12, 0, 0)),
            Ok(utc(2026, 11, 24, 21, 0, 0))
        );
    }

    #[test]
    fn a_closure_longer_than_a_week_still_answers() {
        // Every weekday for three weeks from Monday 2026-11-02 is a holiday.
        let holidays = (0..21)
            .map(|days: i64| date(2026, 11, 2) + days.days())
            .filter(|date| !matches!(date.weekday(), Weekday::Saturday | Weekday::Sunday));
        let close = new_york_close()
            .with_dates(SessionDates::new(holidays, []).unwrap(), None)
            .unwrap();

        // From the Friday before: the Monday after the closure.
        assert_eq!(
            close.next_close_after(utc(2026, 10, 30, 21, 0, 0)),
            Ok(utc(2026, 11, 23, 21, 0, 0))
        );
    }

    #[test]
    fn only_a_listed_early_close_day_closes_early_by_its_local_date() {
        let close = thanksgiving_close();

        // The day after Thanksgiving, in its morning and after its close.
        assert_eq!(close.closes_early_on(utc(2026, 11, 27, 14, 0, 0)), Ok(true));
        assert_eq!(close.closes_early_on(utc(2026, 11, 27, 23, 0, 0)), Ok(true));
        // A regular day, the holiday, a weekend: none closes early.
        for instant in [
            utc(2026, 11, 24, 14, 0, 0),
            utc(2026, 11, 26, 15, 0, 0),
            utc(2026, 11, 28, 15, 0, 0),
        ] {
            assert_eq!(close.closes_early_on(instant), Ok(false));
        }
        // The date is New York's: Saturday 03:00 UTC is still the early-close Friday there, and
        // Friday 03:00 UTC is still Thanksgiving.
        assert_eq!(close.closes_early_on(utc(2026, 11, 28, 3, 0, 0)), Ok(true));
        assert_eq!(close.closes_early_on(utc(2026, 11, 27, 3, 0, 0)), Ok(false));
        // The last instant still has a local date, even 14 hours ahead of UTC (`Timestamp`'s range
        // leaves room for any offset), but that date's close is past the last instant: the
        // calendar cannot say, rather than answering a regular session.
        let ahead = DailySession::new(at(9, 0), at(16, 0), gmt_minus_14()).unwrap();
        assert_eq!(
            ahead.closes_early_on(Timestamp::MAX),
            Err(CalendarError::out_of_range(date(9999, 12, 31)))
        );
    }

    #[test]
    fn the_session_close_on_an_instant_is_its_own_local_dates() {
        let close = thanksgiving_close();

        // Before and after Tuesday's close alike: Tuesday's close.
        let tuesday = Ok(Some(utc(2026, 11, 24, 21, 0, 0)));
        assert_eq!(close.session_close_on(utc(2026, 11, 24, 14, 0, 0)), tuesday);
        assert_eq!(close.session_close_on(utc(2026, 11, 24, 23, 0, 0)), tuesday);
        // The holiday has none; the early-close day closes early.
        assert_eq!(
            close.session_close_on(utc(2026, 11, 26, 15, 0, 0)),
            Ok(None)
        );
        assert_eq!(
            close.session_close_on(utc(2026, 11, 27, 23, 0, 0)),
            Ok(Some(utc(2026, 11, 27, 18, 0, 0)))
        );
        // A weekend has none.
        assert_eq!(
            close.session_close_on(utc(2026, 11, 28, 15, 0, 0)),
            Ok(None)
        );
        // The date is New York's: Tuesday 03:00 UTC is still Monday evening there.
        assert_eq!(
            close.session_close_on(utc(2026, 11, 24, 3, 0, 0)),
            Ok(Some(utc(2026, 11, 23, 21, 0, 0)))
        );
        // A close past the last instant is an error, not a panic (`Etc/GMT-14` is 14 hours ahead
        // of UTC, so the last instant's local date is 9999-12-31, whose close is out of range).
        let ahead = DailySession::new(at(9, 0), at(16, 0), gmt_minus_14()).unwrap();
        let last = Timestamp::MAX;
        assert_eq!(
            ahead.session_close_on(last),
            Err(CalendarError::out_of_range(date(9999, 12, 31)))
        );
        assert_eq!(
            ahead.next_close_after(last),
            Err(CalendarError::out_of_range(date(9999, 12, 31)))
        );
    }

    #[test]
    fn session_dates_refuse_a_weekend_and_a_date_in_both_lists() {
        // Saturday 2026-11-28.
        assert_eq!(
            SessionDates::new([date(2026, 11, 28)], []),
            Err(SessionDatesError::Weekend {
                date: date(2026, 11, 28)
            })
        );
        assert_eq!(
            SessionDates::new([], [date(2026, 11, 29)]),
            Err(SessionDatesError::Weekend {
                date: date(2026, 11, 29)
            })
        );
        assert_eq!(
            SessionDates::new([date(2026, 11, 27)], [date(2026, 11, 27)]),
            Err(SessionDatesError::HolidayAndEarlyClose {
                date: date(2026, 11, 27)
            })
        );
        let dates = SessionDates::new([date(2026, 11, 26)], [date(2026, 11, 27)]).unwrap();
        assert_eq!(
            (dates.holidays(), dates.early_closes()),
            (
                &BTreeSet::from([date(2026, 11, 26)]),
                &BTreeSet::from([date(2026, 11, 27)])
            )
        );
    }

    #[test]
    fn an_early_close_needs_a_time_before_the_regular_close() {
        let early = SessionDates::new([], [date(2026, 11, 27)]).unwrap();

        assert_eq!(
            new_york_close().with_dates(early.clone(), None),
            Err(DailySessionError::EarlyCloseMissing)
        );
        assert_eq!(
            new_york_close().with_dates(early.clone(), Some(at(16, 0))),
            Err(DailySessionError::EarlyCloseNotBeforeClose {
                early_close: at(16, 0),
                close: at(16, 0)
            })
        );
        // Holidays alone need no early close, and an early close may be set with no day using it.
        let holidays = SessionDates::new([date(2026, 11, 26)], []).unwrap();
        let close = new_york_close().with_dates(holidays.clone(), None).unwrap();
        assert_eq!((close.early_close(), close.dates()), (None, &holidays));
        let close = new_york_close()
            .with_dates(SessionDates::default(), Some(at(13, 0)))
            .unwrap();
        assert_eq!(
            (close.early_close(), close.dates()),
            (Some(at(13, 0)), &SessionDates::default())
        );
    }

    #[test]
    fn a_daily_close_with_dates_round_trips_and_is_validated_on_the_way_in() {
        let close = thanksgiving_close();
        let json = serde_json::to_string(&close).unwrap();
        assert_eq!(
            json,
            r#"{"open":"09:30:00","close":"16:00:00","zone":"America/New_York","early_close":"13:00:00","holidays":["2026-11-26"],"early_closes":["2026-11-27"]}"#
        );
        assert_eq!(serde_json::from_str::<DailySession>(&json).unwrap(), close);

        let refused = |json: &str| {
            serde_json::from_str::<DailySession>(json)
                .unwrap_err()
                .to_string()
        };
        assert!(
            refused(r#"{"open":"09:30:00","close":"16:00:00","zone":"UTC","early_closes":["2026-11-27"]}"#)
                .contains("no early-close time")
        );
        assert!(
            refused(
                r#"{"open":"09:30:00","close":"16:00:00","zone":"UTC","holidays":["2026-11-28"]}"#
            )
            .contains("weekend")
        );
        assert!(
            refused(
                r#"{"open":"09:30:00","close":"16:00:00","zone":"UTC","holiday":["2026-11-26"]}"#
            )
            .contains("unknown field")
        );
        // An open is required: a close-only rule from before sessions had opens fails loudly.
        assert!(refused(r#"{"close":"16:00:00","zone":"UTC"}"#).contains("missing field `open`"));
        assert!(
            refused(r#"{"open":"16:00:00","close":"16:00:00","zone":"UTC"}"#)
                .contains("opens and closes at 16:00")
        );

        let dates = SessionDates::new([date(2026, 11, 26)], []).unwrap();
        let json = serde_json::to_string(&dates).unwrap();
        assert_eq!(json, r#"{"holidays":["2026-11-26"]}"#);
        assert_eq!(serde_json::from_str::<SessionDates>(&json).unwrap(), dates);
        assert!(
            serde_json::from_str::<SessionDates>(r#"{"early_closes":["2026-11-26","2026-11-28"]}"#)
                .is_err()
        );
    }

    #[test]
    fn daily_closes_differing_only_in_dates_are_ordered_apart() {
        let plain = new_york_close();
        let early = new_york_close()
            .with_dates(SessionDates::default(), Some(at(13, 0)))
            .unwrap();
        let holiday = new_york_close()
            .with_dates(SessionDates::new([date(2026, 11, 26)], []).unwrap(), None)
            .unwrap();

        assert!(plain < early, "no early close sorts first");
        assert!(plain < holiday, "no dates sort first");
        assert_ne!(early.cmp(&holiday), Ordering::Equal);
    }

    #[test]
    fn a_monday_holiday_moves_fridays_next_close_to_tuesday() {
        // Monday 2027-01-18 is a holiday.
        let close = new_york_close()
            .with_dates(SessionDates::new([date(2027, 1, 18)], []).unwrap(), None)
            .unwrap();

        assert_eq!(
            close.next_close_after(utc(2027, 1, 15, 21, 0, 0)),
            Ok(utc(2027, 1, 19, 21, 0, 0))
        );
        assert_eq!(close.session_close_on(utc(2027, 1, 18, 15, 0, 0)), Ok(None));
    }

    #[test]
    fn an_early_close_follows_daylight_saving() {
        // Friday 2026-07-03 closes at 13:00 EDT = 17:00 UTC, an hour earlier in UTC than a winter
        // early close.
        let close = new_york_close()
            .with_dates(
                SessionDates::new([], [date(2026, 7, 3)]).unwrap(),
                Some(at(13, 0)),
            )
            .unwrap();

        assert_eq!(
            close.next_close_after(utc(2026, 7, 2, 21, 0, 0)),
            Ok(utc(2026, 7, 3, 17, 0, 0))
        );
        assert_eq!(
            close.session_close_on(utc(2026, 7, 3, 12, 0, 0)),
            Ok(Some(utc(2026, 7, 3, 17, 0, 0)))
        );
    }

    fn minutes(n: i64) -> SignedDuration {
        SignedDuration::from_mins(n)
    }

    fn session(open: Timestamp, close: Timestamp) -> Session {
        let date = new_york().to_datetime(close).date();
        Session::new(date, open, close).unwrap()
    }

    #[test]
    fn a_session_is_half_open_and_measures_its_overlap_with_a_range() {
        let open = utc(2026, 11, 24, 14, 30, 0);
        let close = utc(2026, 11, 24, 21, 0, 0);
        assert_eq!(
            Session::new(date(2026, 11, 24), close, open),
            Err(SessionError::NotBeforeClose {
                open: close,
                close: open
            })
        );
        assert!(Session::new(date(2026, 11, 24), open, open).is_err());

        let session = session(open, close);
        assert!(session.contains(open));
        assert!(session.contains(close - SignedDuration::from_nanos(1)));
        assert!(!session.contains(close));
        assert!(!session.contains(open - SignedDuration::from_nanos(1)));
        assert_eq!(session.duration(), minutes(390));
        assert!(!session.closes_early());
        assert!(session.closing_early().closes_early());
        assert_eq!(
            (session.date(), session.open(), session.close()),
            (date(2026, 11, 24), open, close)
        );

        let hour = SignedDuration::from_hours(1);
        // Inside, across either end, around it, beyond it, and an empty or inverted range.
        assert_eq!(session.overlap(open + hour, open + 2 * hour), hour);
        assert_eq!(session.overlap(open - hour, open + hour), hour);
        assert_eq!(session.overlap(close - hour, close + hour), hour);
        assert_eq!(session.overlap(open - hour, close + hour), minutes(390));
        assert_eq!(session.overlap(close, close + hour), SignedDuration::ZERO);
        assert_eq!(session.overlap(open - hour, open), SignedDuration::ZERO);
        assert_eq!(
            session.overlap(open + hour, open + hour),
            SignedDuration::ZERO
        );
        assert_eq!(session.overlap(close, open), SignedDuration::ZERO);
    }

    #[test]
    fn the_session_on_a_date_opens_and_closes_by_the_rule_and_its_dates() {
        let rule = thanksgiving_close();
        // Tuesday 2026-11-24: 09:30 to 16:00 EST.
        let tuesday = rule.session_on(date(2026, 11, 24)).unwrap().unwrap();
        assert_eq!(
            tuesday,
            Session::new(
                date(2026, 11, 24),
                utc(2026, 11, 24, 14, 30, 0),
                utc(2026, 11, 24, 21, 0, 0)
            )
            .unwrap()
        );
        // Thanksgiving and a Saturday have none; the half day keeps its open and closes early.
        assert_eq!(rule.session_on(date(2026, 11, 26)), Ok(None));
        assert_eq!(rule.session_on(date(2026, 11, 28)), Ok(None));
        let friday = rule.session_on(date(2026, 11, 27)).unwrap().unwrap();
        assert_eq!(
            (friday.open(), friday.close(), friday.closes_early()),
            (
                utc(2026, 11, 27, 14, 30, 0),
                utc(2026, 11, 27, 18, 0, 0),
                true
            )
        );
        // In summer, an hour earlier in UTC.
        let summer = rule.session_on(date(2026, 7, 7)).unwrap().unwrap();
        assert_eq!(
            (summer.open(), summer.close()),
            (utc(2026, 7, 7, 13, 30, 0), utc(2026, 7, 7, 20, 0, 0))
        );
        assert_eq!(rule.max_closure_days(), 14);
        assert_eq!(new_york_close().max_closure_days(), 7);
        assert!(!rule.crosses_midnight());
    }

    #[test]
    fn the_session_at_an_instant_includes_its_open_and_not_its_close() {
        let rule = thanksgiving_close();
        let tuesday = rule.session_on(date(2026, 11, 24)).unwrap();
        let open = utc(2026, 11, 24, 14, 30, 0);
        let close = utc(2026, 11, 24, 21, 0, 0);
        let nano = SignedDuration::from_nanos(1);

        assert_eq!(rule.session_at(open - nano), Ok(None));
        assert_eq!(rule.session_at(open), Ok(tuesday));
        assert_eq!(rule.session_at(close - nano), Ok(tuesday));
        assert_eq!(rule.session_at(close), Ok(None));
        // The holiday, the weekend, and a time after the half day's early close.
        assert_eq!(rule.session_at(utc(2026, 11, 26, 16, 0, 0)), Ok(None));
        assert_eq!(rule.session_at(utc(2026, 11, 28, 16, 0, 0)), Ok(None));
        assert_eq!(rule.session_at(utc(2026, 11, 27, 19, 0, 0)), Ok(None));
    }

    #[test]
    fn the_next_open_is_strictly_after_and_skips_holidays_and_weekends() {
        let rule = thanksgiving_close();
        let wednesday_open = utc(2026, 11, 25, 14, 30, 0);
        assert_eq!(
            rule.next_open_after(utc(2026, 11, 25, 9, 0, 0)),
            Ok(wednesday_open)
        );
        assert_eq!(
            rule.next_open_after(wednesday_open - SignedDuration::from_nanos(1)),
            Ok(wednesday_open)
        );
        // At exactly the open, and during the session: the next day's, past the holiday.
        let friday = rule.session_on(date(2026, 11, 27)).unwrap().unwrap();
        assert_eq!(rule.next_open_after(wednesday_open), Ok(friday.open()));
        assert_eq!(
            rule.next_session_after(utc(2026, 11, 25, 16, 0, 0)),
            Ok(friday)
        );
        // From the half day's afternoon, Monday.
        assert_eq!(
            rule.next_open_after(utc(2026, 11, 27, 19, 0, 0)),
            Ok(utc(2026, 11, 30, 14, 30, 0))
        );
    }

    /// Opens 18:00 New York time on the evening before, closes 17:00: a futures-style session.
    fn evening_session() -> DailySession {
        DailySession::new(at(18, 0), at(17, 0), new_york()).unwrap()
    }

    #[test]
    fn a_session_across_midnight_opens_the_evening_before_its_trade_date() {
        let rule = evening_session();
        assert!(rule.crosses_midnight());
        // Monday 2026-11-23's session opens Sunday 18:00 EST and closes Monday 17:00 EST.
        let monday = rule.session_on(date(2026, 11, 23)).unwrap().unwrap();
        assert_eq!(
            (monday.open(), monday.close(), monday.duration()),
            (
                utc(2026, 11, 22, 23, 0, 0),
                utc(2026, 11, 23, 22, 0, 0),
                SignedDuration::from_hours(23)
            )
        );
        // Sunday evening is in Monday's session; Friday evening is in none (Saturday has none).
        assert_eq!(
            rule.session_at(utc(2026, 11, 23, 1, 0, 0)),
            Ok(Some(monday))
        );
        assert_eq!(rule.session_at(utc(2026, 11, 28, 1, 0, 0)), Ok(None));
        assert_eq!(
            rule.next_open_after(utc(2026, 11, 27, 23, 0, 0)),
            Ok(utc(2026, 11, 29, 23, 0, 0))
        );
        // Monday evening belongs to Tuesday's session, and its close is Tuesday's.
        assert_eq!(
            rule.next_close_after(utc(2026, 11, 23, 23, 30, 0)),
            Ok(utc(2026, 11, 24, 22, 0, 0))
        );

        // A Monday holiday removes the whole session, Sunday evening included.
        let holiday = rule
            .with_dates(SessionDates::new([date(2026, 11, 23)], []).unwrap(), None)
            .unwrap();
        assert_eq!(holiday.session_at(utc(2026, 11, 23, 1, 0, 0)), Ok(None));
        assert_eq!(
            holiday.next_open_after(utc(2026, 11, 22, 12, 0, 0)),
            Ok(utc(2026, 11, 23, 23, 0, 0))
        );

        // A half day across midnight closes early on its trade date, still opening the evening
        // before.
        let half_day = evening_session()
            .with_dates(
                SessionDates::new([], [date(2026, 11, 27)]).unwrap(),
                Some(at(12, 0)),
            )
            .unwrap();
        let friday = half_day.session_on(date(2026, 11, 27)).unwrap().unwrap();
        assert_eq!(
            (friday.open(), friday.close(), friday.closes_early()),
            (
                utc(2026, 11, 26, 23, 0, 0),
                utc(2026, 11, 27, 17, 0, 0),
                true
            )
        );
    }

    #[test]
    fn a_daily_session_refuses_a_zero_length_or_an_early_close_outside_it() {
        assert_eq!(
            DailySession::new(at(16, 0), at(16, 0), new_york()),
            Err(DailySessionError::ZeroLengthSession { time: at(16, 0) })
        );
        let early = SessionDates::new([], [date(2026, 11, 27)]).unwrap();
        assert_eq!(
            new_york_close().with_dates(early.clone(), Some(at(9, 30))),
            Err(DailySessionError::EarlyCloseNotAfterOpen {
                early_close: at(9, 30),
                open: at(9, 30)
            })
        );
        assert!(
            new_york_close()
                .with_dates(early.clone(), Some(at(9, 31)))
                .is_ok()
        );
        // Across midnight the early close need only be before the close: the open was the
        // evening before.
        assert!(
            evening_session()
                .with_dates(early.clone(), Some(at(1, 0)))
                .is_ok()
        );
        assert_eq!(
            evening_session().with_dates(early, Some(at(17, 0))),
            Err(DailySessionError::EarlyCloseNotBeforeClose {
                early_close: at(17, 0),
                close: at(17, 0)
            })
        );
    }

    /// Cairo moves its clocks forward at midnight on a Friday (2024-04-26, 00:00 to 01:00), so a
    /// weekday open in the gap moves an hour later, past a close just after the gap.
    #[test]
    fn a_clock_change_that_puts_the_open_after_the_close_is_an_invalid_session() {
        let cairo = zone::get("Africa/Cairo").unwrap();
        let rule = DailySession::new(at(0, 30), at(1, 15), cairo).unwrap();
        let friday = date(2024, 4, 26);
        assert!(matches!(
            rule.session_on(friday),
            Err(CalendarError::InvalidSession { date, .. }) if date == friday
        ));
        // The day before is a regular session.
        assert!(rule.session_on(date(2024, 4, 25)).unwrap().is_some());
    }

    /// Samoa skipped Friday 2011-12-30, so that day's session runs on the 31st. From inside it,
    /// on the 31st, the next close is its own, not Monday's.
    #[test]
    fn an_instant_in_a_session_moved_onto_the_next_date_finds_that_sessions_close() {
        let rule = DailySession::new(at(9, 0), at(16, 0), apia()).unwrap();
        // 10:00 +14:00 on Saturday the 31st.
        let inside = utc(2011, 12, 30, 20, 0, 0);
        let friday_close = utc(2011, 12, 31, 2, 0, 0);
        assert_eq!(rule.next_close_after(inside), Ok(friday_close));
        let session = rule.session_at(inside).unwrap().unwrap();
        assert_eq!(
            (session.date(), session.close()),
            (date(2011, 12, 30), friday_close)
        );
    }

    /// Instants every 47 minutes over three weeks around Thanksgiving and a clock change, for
    /// the evening and the day rule.
    fn grid() -> Vec<Timestamp> {
        let mut instants = Vec::new();
        let mut instant = utc(2026, 10, 28, 0, 0, 0);
        while instant < utc(2026, 11, 3, 0, 0, 0) {
            instants.push(instant);
            instant += minutes(47);
        }
        let mut instant = utc(2026, 11, 20, 0, 0, 0);
        while instant < utc(2026, 12, 2, 0, 0, 0) {
            instants.push(instant);
            instant += minutes(47);
        }
        instants
    }

    fn rules() -> [DailySession; 2] {
        let thanksgiving = SessionDates::new([date(2026, 11, 26)], [date(2026, 11, 27)]).unwrap();
        [
            thanksgiving_close(),
            evening_session()
                .with_dates(thanksgiving, Some(at(12, 0)))
                .unwrap(),
        ]
    }

    #[test]
    fn the_answers_agree_with_one_another_at_every_instant() {
        for rule in rules() {
            for &instant in &grid() {
                let next = rule.next_session_after(instant).unwrap();
                assert!(next.open() > instant);
                assert_eq!(rule.next_open_after(instant), Ok(next.open()));
                match rule.session_at(instant).unwrap() {
                    Some(session) => {
                        assert!(session.contains(instant));
                        assert_eq!(rule.next_close_after(instant), Ok(session.close()));
                        assert_eq!(
                            rule.sessions_between(session.close(), next.open()),
                            Ok(vec![])
                        );
                    }
                    None => {
                        assert_eq!(rule.next_close_after(instant), Ok(next.close()));
                        // Nothing trades from here to the next open.
                        assert_eq!(
                            rule.trading_time_between(instant, next.open()),
                            Ok(SignedDuration::ZERO)
                        );
                    }
                }
                let on_date = rule
                    .session_on(new_york().to_datetime(instant).date())
                    .unwrap();
                assert_eq!(
                    rule.session_close_on(instant),
                    Ok(on_date.map(|session| session.close()))
                );
                assert_eq!(
                    rule.closes_early_on(instant),
                    Ok(on_date.is_some_and(|session| session.closes_early()))
                );
            }
        }
    }

    #[test]
    fn trading_time_is_the_sum_of_overlaps_additive_antisymmetric_and_bounded() {
        for rule in rules() {
            let grid = grid();
            for window in grid.windows(3).step_by(5) {
                let (a, b, c) = (window[0], window[1], window[2]);
                for (start, end) in [(a, c), (grid[0], c), (a, *grid.last().unwrap())] {
                    let time = rule.trading_time_between(start, end).unwrap();
                    let sessions = rule.sessions_between(start, end).unwrap();
                    let sum = sessions
                        .iter()
                        .map(|session| session.overlap(start, end))
                        .fold(SignedDuration::ZERO, |sum, overlap| sum + overlap);
                    assert_eq!(time, sum, "{start} {end}");
                    assert!(sessions.iter().all(|s| s.open() < end && s.close() > start));
                    assert!(sessions.windows(2).all(|w| w[0].close() <= w[1].open()));
                    assert!(SignedDuration::ZERO <= time && time <= end.duration_since(start));
                    assert_eq!(rule.trading_time_between(end, start), Ok(-time));
                }
                let whole = rule.trading_time_between(a, c).unwrap();
                let parts = rule.trading_time_between(a, b).unwrap()
                    + rule.trading_time_between(b, c).unwrap();
                assert_eq!(whole, parts, "{a} {b} {c}");
            }
        }
    }

    /// Trading time against a count of the minutes inside a session, over a week holding the
    /// holiday, the half day and a weekend.
    #[test]
    fn trading_time_matches_a_count_of_minutes_in_session() {
        for rule in rules() {
            let start = utc(2026, 11, 24, 0, 0, 0);
            let end = utc(2026, 12, 1, 0, 0, 0);
            let mut counted = 0;
            let mut minute = start;
            while minute < end {
                if rule.session_at(minute).unwrap().is_some() {
                    counted += 1;
                }
                minute += minutes(1);
            }
            assert_eq!(rule.trading_time_between(start, end), Ok(minutes(counted)));
        }
        // The day rule: Tuesday, Wednesday and Monday whole, Friday until 13:00.
        assert_eq!(
            thanksgiving_close()
                .trading_time_between(utc(2026, 11, 24, 0, 0, 0), utc(2026, 12, 1, 0, 0, 0)),
            Ok(minutes(3 * 390 + 210))
        );
    }

    #[test]
    fn sessions_between_refuses_an_inverted_range_and_excludes_touching_sessions() {
        let rule = new_york_close();
        let open = utc(2026, 11, 24, 14, 30, 0);
        let close = utc(2026, 11, 24, 21, 0, 0);
        assert_eq!(
            rule.sessions_between(close, open),
            Err(CalendarError::InvertedRange {
                start: close,
                end: open
            })
        );
        assert_eq!(rule.sessions_between(open, open), Ok(vec![]));
        let tuesday = rule.session_on(date(2026, 11, 24)).unwrap().unwrap();
        // A range ending at the open, or starting at the close, does not overlap the session.
        assert_eq!(
            rule.sessions_between(utc(2026, 11, 24, 0, 0, 0), open),
            Ok(vec![])
        );
        assert_eq!(
            rule.sessions_between(close, utc(2026, 11, 25, 0, 0, 0)),
            Ok(vec![])
        );
        let nano = SignedDuration::from_nanos(1);
        assert_eq!(
            rule.sessions_between(open - nano, open + nano),
            Ok(vec![tuesday])
        );
        assert_eq!(
            rule.trading_time_between(open - nano, open + nano),
            Ok(nano)
        );
    }

    #[test]
    fn a_closure_longer_than_a_week_still_answers_the_next_open() {
        let holidays = (0..21)
            .map(|days: i64| date(2026, 11, 2) + days.days())
            .filter(|date| !is_weekend(*date));
        let rule = new_york_close()
            .with_dates(SessionDates::new(holidays, []).unwrap(), None)
            .unwrap();
        assert_eq!(
            rule.next_open_after(utc(2026, 10, 30, 21, 0, 0)),
            Ok(utc(2026, 11, 23, 14, 30, 0))
        );
        assert_eq!(
            rule.trading_time_between(utc(2026, 10, 31, 0, 0, 0), utc(2026, 11, 23, 0, 0, 0)),
            Ok(SignedDuration::ZERO)
        );
    }

    /// Answers whatever session it was built with on every weekday, to break the contract.
    #[derive(Debug)]
    struct Broken {
        answer: fn(Date) -> Option<Session>,
    }

    impl SessionCalendar for Broken {
        fn zone(&self) -> &TimeZone {
            static UTC: TimeZone = TimeZone::UTC;
            &UTC
        }

        fn session_on(&self, date: Date) -> Result<Option<Session>, CalendarError> {
            Ok((self.answer)(date))
        }
    }

    /// A [`DailySession`] that knows only the dates from `first` to `last`.
    #[derive(Debug)]
    struct Bounded {
        rule: DailySession,
        first: Date,
        last: Date,
    }

    impl SessionCalendar for Bounded {
        fn zone(&self) -> &TimeZone {
            self.rule.zone()
        }

        fn session_on(&self, date: Date) -> Result<Option<Session>, CalendarError> {
            if date < self.first || date > self.last {
                return Err(CalendarError::out_of_range(date));
            }
            self.rule.session_on(date)
        }
    }

    #[test]
    fn a_calendar_knowing_a_range_of_dates_answers_on_its_first_and_last() {
        // Monday 2026-11-16 to Friday 2026-11-20, New York: 09:30 EST = 14:30 UTC.
        let calendar = Bounded {
            rule: new_york_close(),
            first: date(2026, 11, 16),
            last: date(2026, 11, 20),
        };
        let monday_open = utc(2026, 11, 16, 14, 30, 0);
        let friday_close = utc(2026, 11, 20, 21, 0, 0);

        let monday = calendar.session_at(monday_open).unwrap().unwrap();
        assert_eq!(monday.date(), date(2026, 11, 16));
        assert_eq!(
            calendar
                .session_at(friday_close - minutes(1))
                .unwrap()
                .unwrap()
                .date(),
            date(2026, 11, 20)
        );
        assert_eq!(calendar.session_at(utc(2026, 11, 16, 12, 0, 0)), Ok(None));
        // Before the last known date's open, its next day is not needed.
        assert_eq!(calendar.session_at(utc(2026, 11, 20, 12, 0, 0)), Ok(None));
        assert_eq!(
            calendar.next_close_after(utc(2026, 11, 16, 12, 0, 0)),
            Ok(monday.close())
        );
        assert_eq!(
            calendar.next_open_after(utc(2026, 11, 16, 12, 0, 0)),
            Ok(monday_open)
        );
        assert_eq!(
            calendar.next_close_after(friday_close - minutes(1)),
            Ok(friday_close)
        );
        assert_eq!(
            calendar.trading_time_between(monday_open, friday_close),
            Ok(SignedDuration::from_mins(5 * 390))
        );
        assert_eq!(
            calendar
                .sessions_between(monday_open, friday_close)
                .unwrap()
                .len(),
            5
        );

        // An answer that lies past the known dates is still refused.
        assert_eq!(
            calendar.next_close_after(friday_close),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
        let saturday = utc(2026, 11, 21, 15, 0, 0);
        assert_eq!(
            calendar.session_at(saturday),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
        assert_eq!(
            calendar.next_close_after(saturday),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
        // A range starting or ending on a date past the known ones is refused too.
        assert_eq!(
            calendar.sessions_between(monday_open, saturday),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
        assert_eq!(
            calendar.trading_time_between(utc(2026, 11, 15, 15, 0, 0), friday_close),
            Err(CalendarError::out_of_range(date(2026, 11, 15)))
        );
        // From the last known close on, Saturday's session might open that evening.
        assert_eq!(
            calendar.session_at(friday_close),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
        assert_eq!(
            calendar.trading_time_between(monday_open, friday_close + minutes(60)),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
        // Saturday 00:00 EST: a range ending at a date's midnight still reads that date.
        assert_eq!(
            calendar.sessions_between(monday_open, utc(2026, 11, 21, 5, 0, 0)),
            Err(CalendarError::out_of_range(date(2026, 11, 21)))
        );
    }

    /// Sessions opening the evening before their date: past the last known date's close, the
    /// market may be open in a session dated past the known dates, so that is refused.
    #[test]
    fn a_bounded_calendar_of_evening_sessions_refuses_past_its_last_close() {
        // Monday 2026-11-16 to Wednesday 2026-11-18, 18:00 to 17:00 New York (23:00 to 22:00
        // UTC).
        let calendar = Bounded {
            rule: evening_session(),
            first: date(2026, 11, 16),
            last: date(2026, 11, 18),
        };
        let wednesday_noon = utc(2026, 11, 18, 17, 0, 0);
        let wednesday_close = utc(2026, 11, 18, 22, 0, 0);
        assert_eq!(
            calendar
                .session_at(wednesday_noon)
                .unwrap()
                .unwrap()
                .close(),
            wednesday_close
        );
        assert_eq!(
            calendar.trading_time_between(wednesday_noon, wednesday_close),
            Ok(SignedDuration::from_hours(5))
        );
        // Wednesday 19:00 EST, when Thursday's session would be open.
        let wednesday_evening = utc(2026, 11, 19, 0, 0, 0);
        assert_eq!(
            calendar.session_at(wednesday_evening),
            Err(CalendarError::out_of_range(date(2026, 11, 19)))
        );
        assert_eq!(
            calendar.trading_time_between(wednesday_noon, wednesday_evening),
            Err(CalendarError::out_of_range(date(2026, 11, 19)))
        );

        // On the first known date, Monday's session opened on Sunday, a date not known; from
        // Monday 00:00 EST to its close is 17 hours.
        let monday_midnight = utc(2026, 11, 16, 5, 0, 0);
        let monday_close = utc(2026, 11, 16, 22, 0, 0);
        assert_eq!(
            calendar
                .session_at(monday_midnight)
                .unwrap()
                .unwrap()
                .close(),
            monday_close
        );
        assert_eq!(calendar.next_close_after(monday_midnight), Ok(monday_close));
        assert_eq!(
            calendar.trading_time_between(monday_midnight, monday_close),
            Ok(SignedDuration::from_hours(17))
        );
    }

    /// A calendar that cannot be consulted on the day before an instant's: that error is
    /// answered, unlike a date it does not know.
    #[test]
    fn an_error_other_than_out_of_range_on_a_neighbouring_date_is_answered() {
        #[derive(Debug)]
        struct FailsOn(DailySession, Date);

        impl SessionCalendar for FailsOn {
            fn zone(&self) -> &TimeZone {
                self.0.zone()
            }

            fn session_on(&self, date: Date) -> Result<Option<Session>, CalendarError> {
                if date == self.1 {
                    return Err(CalendarError::unavailable("down"));
                }
                self.0.session_on(date)
            }
        }

        let calendar = FailsOn(new_york_close(), date(2026, 11, 16));
        // Tuesday 08:00 EST, before its open: both look at Monday.
        let tuesday_morning = utc(2026, 11, 17, 13, 0, 0);
        assert_eq!(
            calendar.next_close_after(tuesday_morning),
            Err(CalendarError::unavailable("down"))
        );
        assert_eq!(
            calendar.session_at(tuesday_morning),
            Err(CalendarError::unavailable("down"))
        );
    }

    #[test]
    fn a_calendar_breaking_its_contract_is_reported_not_trusted() {
        let instant = utc(2026, 11, 24, 12, 0, 0);
        // Every date answers Tuesday's session.
        let misdated = Broken {
            answer: |_| {
                Some(session(
                    utc(2026, 11, 24, 14, 30, 0),
                    utc(2026, 11, 24, 21, 0, 0),
                ))
            },
        };
        assert!(matches!(
            misdated.next_close_after(instant),
            Err(CalendarError::Inconsistent { .. })
        ));
        assert!(matches!(
            misdated.session_at(instant),
            Err(CalendarError::Inconsistent { .. })
        ));
        assert!(matches!(
            misdated.session_close_on(utc(2026, 11, 25, 12, 0, 0)),
            Err(CalendarError::Inconsistent { .. })
        ));

        // Each date's session runs two days, overlapping the next.
        let overlapping = Broken {
            answer: |date| {
                let open = TimeZone::UTC.to_timestamp(date.at(0, 0, 0, 0)).unwrap();
                Some(Session::new(date, open, open + SignedDuration::from_hours(48)).unwrap())
            },
        };
        assert!(matches!(
            overlapping.sessions_between(instant, instant + SignedDuration::from_hours(72)),
            Err(CalendarError::Inconsistent { .. })
        ));
        assert!(matches!(
            overlapping.trading_time_between(instant, instant + SignedDuration::from_hours(72)),
            Err(CalendarError::Inconsistent { .. })
        ));
        // The scan after an instant sees the day before's session still open when today's opens.
        assert!(matches!(
            overlapping.next_open_after(instant),
            Err(CalendarError::Inconsistent { .. })
        ));

        // No session ever: the scans give up after the closure bound, a day before and three past.
        let closed = Broken { answer: |_| None };
        assert_eq!(
            closed.next_close_after(instant),
            Err(CalendarError::NoSessionWithin {
                after: instant,
                days: 404
            })
        );
        assert_eq!(
            closed.next_open_after(instant),
            Err(CalendarError::NoSessionWithin {
                after: instant,
                days: 404
            })
        );
        assert_eq!(
            closed.trading_time_between(instant, instant + SignedDuration::from_hours(240)),
            Ok(SignedDuration::ZERO)
        );
    }

    #[test]
    fn sessions_after_counts_sessions_past_weekends_and_holidays() {
        let close = thanksgiving_close();
        // Wednesday 2026-11-25 at noon EST, inside Wednesday's session: strictly after, so the
        // first is Friday's half day (Thursday is Thanksgiving), then Monday to Wednesday.
        let wednesday_noon = utc(2026, 11, 25, 17, 0, 0);
        let sessions = close.sessions_after(wednesday_noon, 4).unwrap();
        let dates: Vec<Date> = sessions.iter().map(Session::date).collect();
        assert_eq!(
            dates,
            [
                date(2026, 11, 27),
                date(2026, 11, 30),
                date(2026, 12, 1),
                date(2026, 12, 2)
            ]
        );
        assert!(sessions[0].closes_early());
        assert!(!sessions[1].closes_early());
        assert_eq!(close.sessions_after(wednesday_noon, 0), Ok(vec![]));

        // At exactly an open, that session is not after it.
        let monday_open = utc(2026, 11, 30, 14, 30, 0);
        assert_eq!(
            close.sessions_after(monday_open, 1).unwrap()[0].date(),
            date(2026, 12, 1)
        );

        // Four years of sessions, each the one next_session_after gives from the one before.
        // Their weekends and holidays add up to more dates than the closure bound, which limits
        // only a run of them.
        let years = close.sessions_after(wednesday_noon, 1100).unwrap();
        assert_eq!(years.len(), 1100);
        let mut after = wednesday_noon;
        for session in years {
            assert_eq!(close.next_session_after(after), Ok(session));
            after = session.open();
        }
    }

    #[test]
    fn sessions_after_starts_from_a_session_dated_the_day_before_the_instant() {
        // Each date's session opens half an hour after the next midnight, as one moved past local
        // midnight would: the first after midnight on Thursday 2026-11-19 is Wednesday's.
        let past_midnight = Broken {
            answer: |date| {
                let open = TimeZone::UTC
                    .to_timestamp(date.tomorrow().unwrap().at(0, 30, 0, 0))
                    .unwrap();
                Some(Session::new(date, open, open + SignedDuration::from_hours(1)).unwrap())
            },
        };
        let thursday_midnight = utc(2026, 11, 19, 0, 0, 0);
        let sessions = past_midnight.sessions_after(thursday_midnight, 3).unwrap();
        let dates: Vec<Date> = sessions.iter().map(Session::date).collect();
        assert_eq!(
            dates,
            [date(2026, 11, 18), date(2026, 11, 19), date(2026, 11, 20)]
        );
        assert_eq!(sessions[0].open(), utc(2026, 11, 19, 0, 30, 0));
    }

    #[test]
    fn sessions_after_fails_past_the_dates_a_calendar_knows() {
        // Monday 2026-11-16 to Friday 2026-11-20, New York.
        let calendar = Bounded {
            rule: new_york_close(),
            first: date(2026, 11, 16),
            last: date(2026, 11, 20),
        };
        let monday_morning = utc(2026, 11, 16, 12, 0, 0);
        let week = calendar.sessions_after(monday_morning, 5).unwrap();
        assert_eq!(week.first().map(Session::date), Some(date(2026, 11, 16)));
        assert_eq!(week.last().map(Session::date), Some(date(2026, 11, 20)));
        // One more needs Saturday's date, which the calendar does not know; so does any count
        // past it, without reserving room for it first.
        let past = Err(CalendarError::out_of_range(date(2026, 11, 21)));
        assert_eq!(calendar.sessions_after(monday_morning, 6), past);
        assert_eq!(calendar.sessions_after(monday_morning, usize::MAX), past);

        // No session ever: the first is looked for as next_session_after looks; a count of none
        // reads nothing.
        let closed = Broken { answer: |_| None };
        let instant = utc(2026, 11, 18, 12, 0, 0);
        assert_eq!(
            closed.sessions_after(instant, 1),
            Err(CalendarError::NoSessionWithin {
                after: instant,
                days: 404
            })
        );
        let unavailable = Broken {
            answer: |_| panic!("no date is read for a count of none"),
        };
        assert_eq!(unavailable.sessions_after(instant, 0), Ok(vec![]));
    }

    #[test]
    fn sessions_after_refuses_a_closure_too_long_and_overlapping_sessions() {
        // An hour from each midnight, up to Friday 2026-11-20 and none after.
        let ending = Broken {
            answer: |date| {
                let open = TimeZone::UTC.to_timestamp(date.at(0, 0, 0, 0)).unwrap();
                (date <= civil::date(2026, 11, 20)).then(|| {
                    Session::new(date, open, open + SignedDuration::from_hours(1)).unwrap()
                })
            },
        };
        let wednesday_noon = utc(2026, 11, 18, 12, 0, 0);
        assert_eq!(
            ending
                .sessions_after(wednesday_noon, 2)
                .map(|sessions| sessions.len()),
            Ok(2)
        );
        // After Friday's session, the closure bound plus one dates with none.
        assert_eq!(
            ending.sessions_after(wednesday_noon, 3),
            Err(CalendarError::NoSessionWithin {
                after: utc(2026, 11, 20, 0, 0, 0),
                days: 401
            })
        );

        // Thursday 2026-11-19's session runs two days, over Friday's open.
        let overlapping = Broken {
            answer: |date| {
                let open = TimeZone::UTC.to_timestamp(date.at(0, 0, 0, 0)).unwrap();
                let hours = if date == civil::date(2026, 11, 19) {
                    48
                } else {
                    1
                };
                Some(Session::new(date, open, open + SignedDuration::from_hours(hours)).unwrap())
            },
        };
        assert_eq!(
            overlapping
                .sessions_after(wednesday_noon, 1)
                .map(|sessions| sessions.len()),
            Ok(1)
        );
        assert!(matches!(
            overlapping.sessions_after(wednesday_noon, 2),
            Err(CalendarError::Inconsistent { .. })
        ));
    }

    #[test]
    fn sessions_that_touch_tile_time_without_overlapping() {
        // Each date's session runs from its midnight to the next, closing as the next opens.
        let around_the_clock = Broken {
            answer: |date| {
                let open = TimeZone::UTC.to_timestamp(date.at(0, 0, 0, 0)).unwrap();
                Some(Session::new(date, open, open + SignedDuration::from_hours(24)).unwrap())
            },
        };
        let start = utc(2026, 11, 24, 6, 0, 0);
        let end = start + SignedDuration::from_hours(72);
        assert_eq!(
            around_the_clock.sessions_between(start, end).unwrap().len(),
            4
        );
        assert_eq!(
            around_the_clock.trading_time_between(start, end),
            Ok(SignedDuration::from_hours(72))
        );
    }

    #[test]
    fn equal_daily_sessions_hash_alike_and_different_ones_apart() {
        use std::hash::DefaultHasher;
        let hash = |session: &DailySession| {
            let mut hasher = DefaultHasher::new();
            session.hash(&mut hasher);
            hasher.finish()
        };
        let alias =
            DailySession::new(at(9, 30), at(16, 0), zone::get("US/Eastern").unwrap()).unwrap();
        assert_eq!(alias, new_york_close());
        assert_eq!(hash(&alias), hash(&new_york_close()));
        assert_ne!(hash(&new_york_close()), hash(&thanksgiving_close()));
        assert_ne!(hash(&new_york_close()), hash(&evening_session()));
    }

    #[test]
    fn the_ends_of_time_are_errors_or_answers_never_panics() {
        for zone in [
            gmt_minus_14(),
            zone::get("Etc/GMT+12").unwrap(),
            TimeZone::UTC,
        ] {
            for rule in [
                DailySession::new(at(9, 30), at(16, 0), zone.clone()).unwrap(),
                DailySession::new(at(18, 0), at(17, 0), zone.clone()).unwrap(),
            ] {
                for instant in [Timestamp::MIN, Timestamp::MAX] {
                    let _ = rule.session_at(instant);
                    let _ = rule.next_open_after(instant);
                    let _ = rule.next_close_after(instant);
                    let _ = rule.session_close_on(instant);
                    let _ = rule.closes_early_on(instant);
                    let _ = rule.sessions_between(Timestamp::MIN, instant);
                    let _ = rule.trading_time_between(instant, Timestamp::MIN);
                }
                // No close is left after the last instant.
                assert!(matches!(
                    rule.next_close_after(Timestamp::MAX),
                    Err(CalendarError::OutOfRange { .. })
                ));
            }
        }
    }

    #[test]
    fn a_calendar_answers_through_a_trait_object() {
        fn ask(calendar: &dyn SessionCalendar, instant: Timestamp) -> SignedDuration {
            calendar.next_open_after(instant).unwrap();
            calendar.session_at(instant).unwrap();
            calendar
                .trading_time_between(instant, instant + SignedDuration::from_hours(24))
                .unwrap()
        }
        let shared: std::sync::Arc<dyn SessionCalendar> = std::sync::Arc::new(new_york_close());
        let instant = utc(2026, 11, 24, 12, 0, 0);
        assert_eq!(ask(shared.as_ref(), instant), minutes(390));
        assert_eq!(ask(&new_york_close(), instant), minutes(390));
    }

    #[test]
    fn the_calendar_gives_its_zone() {
        assert_eq!(SessionCalendar::zone(&new_york_close()), &new_york());
    }
}
