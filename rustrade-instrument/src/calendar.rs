//! [`SessionCalendar`] answers when trading sessions close: the first close after an instant,
//! which is what a day order's lifetime needs, and the close of the session on an instant's own
//! date, which is what a rule set before the close of a given day needs. [`DailyClose`] answers
//! both from a fixed rule: one close time in a time zone, every weekday, except the market
//! holidays and early closes listed in its [`SessionDates`].

use jiff::{
    Timestamp,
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

/// When a market's trading sessions close.
///
/// Instants go in and come out in UTC. The trading days and the close times are the
/// implementation's own business, so a fixed daily rule ([`DailyClose`]) and an exchange calendar
/// with holidays and early closes answer through the same methods. The time zone is given by
/// [`zone`](Self::zone), for a rule set by local date or time of day, such as one that holds only
/// on an option's expiry day.
///
/// # Contract
/// [`next_close_after`](Self::next_close_after) answers a close **strictly after** `after`: at
/// exactly a close, it answers the next session's. A caller relies on this to step from one
/// close to the next, and may treat an answer not after `after` as a broken calendar.
///
/// [`closes_early_on`](Self::closes_early_on) answers `true` only for a date that has a session:
/// one [`session_close_on`](Self::session_close_on) answers a close for.
pub trait SessionCalendar: Debug + Send + Sync {
    /// The first session close strictly after `after`.
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say: for example, `after` is past the last
    /// session it knows of.
    fn next_close_after(&self, after: Timestamp) -> Result<Timestamp, CalendarError>;

    /// The close of the session on the date `instant` falls on, in the calendar's own time zone,
    /// or `None` if that date has no session (a weekend or a holiday).
    ///
    /// The close may be before or after `instant`: this answers which day `instant` belongs to,
    /// not what comes next. A calendar whose sessions run past midnight answers the session that
    /// closes on that date.
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say: for example, the date is outside the
    /// sessions it knows of.
    fn session_close_on(&self, instant: Timestamp) -> Result<Option<Timestamp>, CalendarError>;

    /// Whether the session on the date `instant` falls on, in the calendar's own time zone, closes
    /// early: `false` for a regular session and for a date with no session.
    ///
    /// For a rule set at a time of day that a venue moves on its half days, such as a deadline
    /// that is later on a regular day than on an early-close day.
    ///
    /// # Errors
    /// A [`CalendarError`] if the calendar cannot say, as for
    /// [`session_close_on`](Self::session_close_on).
    fn closes_early_on(&self, instant: Timestamp) -> Result<bool, CalendarError>;

    /// The time zone the calendar dates its sessions in: the zone whose local date
    /// [`session_close_on`](Self::session_close_on) reads an instant on.
    fn zone(&self) -> TimeZone;
}

/// Why a [`SessionCalendar`] could not answer.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CalendarError {
    /// The calendar knows of no session close after `after`.
    #[error("no session close is known after {after}")]
    #[non_exhaustive]
    OutOfRange {
        /// The instant the calendar was asked from.
        after: Timestamp,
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
    pub fn out_of_range(after: Timestamp) -> Self {
        Self::OutOfRange { after }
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
/// `SessionDates` is given to the [`DailyClose`] of each class
/// ([`DailyClose::with_dates`]).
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

/// A session close at one local time of day, every weekday by the date in `zone`, except the
/// days its [`SessionDates`] list: no session on a holiday, and an early close on an early-close
/// day.
///
/// A fixed rule, not an exchange's own calendar: the holidays and early closes are what the user
/// lists ([`with_dates`](Self::with_dates)), and with none listed it answers a close on every
/// weekday, a market holiday included, and the regular close on a half day.
///
/// `zone` is an IANA zone, so the close moves with daylight saving: 16:00 in `America/New_York`
/// is 20:00 UTC in summer and 21:00 UTC in winter. A close falling in a daylight-saving gap or
/// overlap is placed as [`instant_at_local`] places it.
///
/// Two rules are equal when their times, dates and zone names are: zones are compared by their
/// IANA name (an alias by its primary name, so `US/Eastern` equals `America/New_York`), and a
/// fixed offset by its offset. A zone with neither, such as a POSIX rule, equals any other such
/// zone here; such a rule also cannot be serialised, which writes the zone's IANA name.
///
/// ```
/// ```
/// use jiff::civil::{date, time};
/// use rustrade_instrument::{
///     calendar::{DailyClose, SessionCalendar, SessionDates},
///     zone,
/// };
///
/// let utc = |d, h| date(2026, 11, d).at(h, 0, 0, 0).in_tz("UTC").unwrap().timestamp();
/// let close = DailyClose::new(time(16, 0, 0, 0), zone::new_york());
/// // Friday 2026-11-13 after the close: the next close is Monday's.
/// assert_eq!(close.next_close_after(utc(13, 22)), Ok(utc(16, 21)));
///
/// // Thanksgiving is a holiday and the day after it closes at 13:00.
/// let date = |d| date(2026, 11, d);
/// let close = close
///     .with_dates(
///         SessionDates::new([date(26)], [date(27)]).unwrap(),
///         Some(time(13, 0, 0, 0)),
///     )
///     .unwrap();
/// // After Wednesday's close, the next close is Friday's early one, 13:00 EST.
/// assert_eq!(close.next_close_after(utc(25, 22)), Ok(utc(27, 18)));
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "DailyCloseRepr", into = "DailyCloseRepr")]
pub struct DailyClose {
    close: Time,
    zone: TimeZone,
    early_close: Option<Time>,
    dates: SessionDates,
}

impl DailyClose {
    /// A close at local time `close` in `zone`, every weekday, with no holidays and no early
    /// closes.
    pub fn new(close: Time, zone: TimeZone) -> Self {
        Self {
            close,
            zone,
            early_close: None,
            dates: SessionDates::default(),
        }
    }

    /// This rule, with no session on the holidays of `dates` and a close at local time
    /// `early_close` on its early-close days, replacing any dates and early close it had.
    ///
    /// `early_close` may be `None` only if `dates` lists no early-close day. One set with no
    /// early-close day to use it is kept, so a class keeps its early-close time in a year with no
    /// half day listed; such a rule answers as one without it but is not equal to it.
    ///
    /// # Errors
    /// - [`DailyCloseError::EarlyCloseMissing`] if `dates` lists an early-close day and
    ///   `early_close` is `None`.
    /// - [`DailyCloseError::EarlyCloseNotBeforeClose`] if `early_close` is not before the
    ///   regular close.
    pub fn with_dates(
        self,
        dates: SessionDates,
        early_close: Option<Time>,
    ) -> Result<Self, DailyCloseError> {
        match early_close {
            None if !dates.early_closes.is_empty() => Err(DailyCloseError::EarlyCloseMissing),
            Some(early_close) if early_close >= self.close => {
                Err(DailyCloseError::EarlyCloseNotBeforeClose {
                    early_close,
                    close: self.close,
                })
            }
            _ => Ok(Self {
                early_close,
                dates,
                ..self
            }),
        }
    }

    /// The local time of day of the regular close.
    pub fn close(&self) -> Time {
        self.close
    }

    /// The zone the close is in.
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

/// What a [`DailyClose`] compares and hashes its zone by: the zone's IANA name, then its offset
/// if it is fixed. [`TimeZone`] has no order or hash of its own.
fn zone_key(zone: &TimeZone) -> (Option<&str>, Option<i32>) {
    (
        crate::zone::name(zone),
        zone.to_fixed_offset().ok().map(|offset| offset.seconds()),
    )
}

impl PartialEq for DailyClose {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for DailyClose {}

impl Hash for DailyClose {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.close.hash(state);
        zone_key(&self.zone).hash(state);
        self.early_close.hash(state);
        self.dates.hash(state);
    }
}

/// Ordered by close time, then by zone name, then by early close and dates.
impl Ord for DailyClose {
    fn cmp(&self, other: &Self) -> Ordering {
        self.close
            .cmp(&other.close)
            .then_with(|| zone_key(&self.zone).cmp(&zone_key(&other.zone)))
            .then_with(|| self.early_close.cmp(&other.early_close))
            .then_with(|| self.dates.cmp(&other.dates))
    }
}

impl PartialOrd for DailyClose {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl SessionCalendar for DailyClose {
    fn next_close_after(&self, after: Timestamp) -> Result<Timestamp, CalendarError> {
        // A session lies within `holidays + 1` weeks of `after`'s local date: past that date, whose
        // close may already have passed, those weeks hold at least `5 * weeks - 1` weekdays, more
        // than the holidays can take.
        let dates = 7 * (self.dates.holidays.len() + 1);
        let mut date = local_date(&self.zone, after);
        for _ in 0..dates {
            if let Some(time) = self.close_time_on(date)
                && let Some(close) = instant_at_local(&self.zone, date, time)
                && close > after
            {
                return Ok(close);
            }
            date = date
                .tomorrow()
                .map_err(|_| CalendarError::out_of_range(after))?;
        }
        Err(CalendarError::out_of_range(after))
    }

    fn session_close_on(&self, instant: Timestamp) -> Result<Option<Timestamp>, CalendarError> {
        let date = local_date(&self.zone, instant);
        self.close_time_on(date)
            .map(|time| {
                instant_at_local(&self.zone, date, time).ok_or(CalendarError::out_of_range(instant))
            })
            .transpose()
    }

    fn closes_early_on(&self, instant: Timestamp) -> Result<bool, CalendarError> {
        let date = local_date(&self.zone, instant);
        // `SessionDates` refuses a weekend or holiday early close, so a listed date has a session.
        Ok(self.dates.early_closes.contains(&date))
    }

    fn zone(&self) -> TimeZone {
        self.zone.clone()
    }
}

/// [`DailyClose`]'s serialised form, validated on the way in.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DailyCloseRepr {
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

impl TryFrom<DailyCloseRepr> for DailyClose {
    type Error = DailyCloseError;

    fn try_from(repr: DailyCloseRepr) -> Result<Self, Self::Error> {
        let DailyCloseRepr {
            close,
            zone,
            early_close,
            holidays,
            early_closes,
        } = repr;
        let dates = SessionDates::new(holidays, early_closes)?;
        Self::new(close, zone).with_dates(dates, early_close)
    }
}

impl From<DailyClose> for DailyCloseRepr {
    fn from(close: DailyClose) -> Self {
        let DailyClose {
            close,
            zone,
            early_close,
            dates:
                SessionDates {
                    holidays,
                    early_closes,
                },
        } = close;
        Self {
            close,
            zone,
            early_close,
            holidays,
            early_closes,
        }
    }
}

/// Why a [`DailyClose`] was refused.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DailyCloseError {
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
        zone::new_york()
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

    fn new_york_close() -> DailyClose {
        DailyClose::new(at(16, 0), new_york())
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
        let tokyo = DailyClose::new(at(15, 0), zone::get("Asia/Tokyo").unwrap());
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
            (
                new_york(),
                civil::date(2026, 3, 8),
                at(2, 0),
            ),
            (
                london(),
                civil::date(2027, 3, 28),
                at(1, 0),
            ),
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
            (
                new_york(),
                civil::date(2026, 11, 1),
                at(1, 0),
            ),
            (
                london(),
                civil::date(2026, 10, 25),
                at(1, 0),
            ),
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

        let close = DailyClose::new(at(16, 0), apia.clone());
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
        let close = DailyClose::new(at(16, 30), london());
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
        let close = DailyClose::new(at(16, 0), TimeZone::UTC);
        assert_eq!(
            close.next_close_after(Timestamp::MAX),
            Err(CalendarError::out_of_range(Timestamp::MAX))
        );
    }

    #[test]
    fn a_daily_close_round_trips_through_json_and_orders_by_time_then_zone() {
        let close = new_york_close();
        let json = serde_json::to_string(&close).unwrap();
        assert_eq!(json, r#"{"close":"16:00:00","zone":"America/New_York"}"#);
        assert_eq!(serde_json::from_str::<DailyClose>(&json).unwrap(), close);

        let london = DailyClose::new(at(16, 0), london());
        assert!(london > close, "Europe/London sorts after America/New_York");
        assert!(DailyClose::new(at(15, 0), self::london()) < close);
        assert_eq!(close.cmp(&close), Ordering::Equal);
        assert_eq!((london.close(), london.zone()), (at(16, 0), &self::london()));
    }

    fn date(y: i16, m: i8, d: i8) -> Date {
        civil::date(y, m, d)
    }

    /// New York at 16:00, with Thanksgiving 2026 (Thursday 11-26) a holiday and the day after it
    /// closing at 13:00.
    fn thanksgiving_close() -> DailyClose {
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
        // The last instant still has a local date, even 14 hours ahead of UTC: `Timestamp`'s range
        // leaves room for any offset.
        let ahead = DailyClose::new(at(16, 0), gmt_minus_14());
        assert_eq!(ahead.closes_early_on(Timestamp::MAX), Ok(false));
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
        let ahead = DailyClose::new(at(16, 0), gmt_minus_14());
        let last = Timestamp::MAX;
        assert_eq!(
            ahead.session_close_on(last),
            Err(CalendarError::out_of_range(last))
        );
        assert_eq!(
            ahead.next_close_after(last),
            Err(CalendarError::out_of_range(last))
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
            Err(DailyCloseError::EarlyCloseMissing)
        );
        assert_eq!(
            new_york_close().with_dates(early.clone(), Some(at(16, 0))),
            Err(DailyCloseError::EarlyCloseNotBeforeClose {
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
            r#"{"close":"16:00:00","zone":"America/New_York","early_close":"13:00:00","holidays":["2026-11-26"],"early_closes":["2026-11-27"]}"#
        );
        assert_eq!(serde_json::from_str::<DailyClose>(&json).unwrap(), close);

        let refused = |json: &str| {
            serde_json::from_str::<DailyClose>(json)
                .unwrap_err()
                .to_string()
        };
        assert!(
            refused(r#"{"close":"16:00:00","zone":"UTC","early_closes":["2026-11-27"]}"#)
                .contains("no early-close time")
        );
        assert!(
            refused(r#"{"close":"16:00:00","zone":"UTC","holidays":["2026-11-28"]}"#)
                .contains("weekend")
        );
        assert!(
            refused(r#"{"close":"16:00:00","zone":"UTC","holiday":["2026-11-26"]}"#)
                .contains("unknown field")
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

    #[test]
    fn the_calendar_gives_its_zone() {
        assert_eq!(SessionCalendar::zone(&new_york_close()), new_york());
    }
}
