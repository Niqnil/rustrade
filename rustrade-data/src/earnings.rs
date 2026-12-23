//! Earnings releases: when an issuer reports a fiscal period's results, in one shape for every
//! provider.
//!
//! An [`EarningsRelease`] is one provider's statement about one release: the period it reports,
//! its date and time of day, and how certain the date is. Providers that report past releases
//! and providers that publish a calendar of coming ones both return it, so their records can be
//! merged.
//!
//! # Identity and revisions
//! A release is identified by its [`EarningsKey`]: the issuer's symbol and the fiscal period it
//! reports, named by the calendar month end nearest the period's last day
//! ([`nearest_month_end`]). Providers disagree on that last day: one gives the exact date, such
//! as a Saturday for an issuer whose fiscal year has 52 or 53 weeks, and another rounds it to a
//! month end. Their records of the same release have the same key all the same.
//!
//! Providers revise coming dates in place and keep no history of a change, so a moved date shows
//! up as a second record with the same key and a later [`known_at`](EarningsRelease::known_at).
//! Two records with the same key describe the same release; the later one supersedes the earlier,
//! and a record that the release has happened supersedes any that does not say so.
//! [`EarningsStore`] keeps them all and applies that order.
//!
//! # Point in time
//! [`known_at`](EarningsRelease::known_at) is the earliest instant the record's content is known
//! to have been public: the release itself for a past release, or the moment the library fetched
//! the record when the provider gives no better time. A backtest that only uses records whose
//! `known_at` is at or before its clock uses only what had been made public by then.
//!
//! That bounds when the content was public, not when a provider could return it. A provider can
//! publish a record well after its `known_at`: SEC EDGAR, for one, returns a release only once
//! the period's quarterly or annual report is filed, often weeks later. A backtest that must only
//! see what a given provider would have returned live has to apply that provider's delay itself.
//!
//! No provider records when an issuer announced a coming date, so a calendar's `known_at` is only
//! as early as its first fetch. Records fetched and kept over time are the only history of a
//! calendar.
//!
//! [`EarningsStore`] answers from such records the next and the previous release of a symbol as
//! of any instant, from the records public by then.

use jiff::{
    Timestamp,
    civil::{Date, Time},
};
use rustrade_instrument::calendar::{CalendarError, SessionCalendar};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

mod store;

pub use store::EarningsStore;

/// One provider's statement about one earnings release. See the [module documentation](self).
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`EarningsRelease::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct EarningsRelease {
    /// The issuer's ticker symbol, as the caller named it to the provider.
    pub symbol: SmolStr,
    /// The last day of the fiscal period whose results the release reports, as the provider gives
    /// it. Issuers with 52- or 53-week years end their periods on a weekday near a month end; some
    /// providers give that day, and others round it to the month end.
    /// [`key`](Self::key) names the period by the nearest month end, which both agree on.
    pub fiscal_period_end: Date,
    /// The release's date in the local time of the issuer's listing exchange (New York for US
    /// issuers). It can fall on a day without a session.
    pub date: Date,
    /// When in the trading day the release came, or is expected to come.
    pub timing: ReleaseTiming,
    /// How certain the date is.
    pub status: ReleaseStatus,
    /// The earliest instant this record's content is known to have been public. See
    /// ["Point in time"](self#point-in-time).
    pub known_at: Timestamp,
    /// Where the record came from.
    pub source: ReleaseSource,
}

impl EarningsRelease {
    /// A record of the release of `symbol`'s results for the fiscal period ending
    /// `fiscal_period_end`, reported by `source`.
    ///
    /// ```
    /// use jiff::Timestamp;
    /// use rustrade_data::earnings::{
    ///     EarningsProvider, EarningsRelease, ReleaseSource, ReleaseStatus, ReleaseTiming,
    /// };
    ///
    /// let known_at = "2026-01-28T21:30:00Z".parse::<jiff::Timestamp>().unwrap();
    /// let release = EarningsRelease::new(
    ///     "XYZ",
    ///     jiff::civil::date(2025, 12, 31),
    ///     jiff::civil::date(2026, 1, 28),
    ///     ReleaseTiming::AfterClose,
    ///     ReleaseStatus::Reported,
    ///     known_at,
    ///     ReleaseSource::new(EarningsProvider::SecEdgar, known_at).with_record_id("0000001234-26-000002"),
    /// );
    /// assert_eq!(release.key().symbol(), "XYZ");
    /// ```
    pub fn new(
        symbol: impl Into<SmolStr>,
        fiscal_period_end: Date,
        date: Date,
        timing: ReleaseTiming,
        status: ReleaseStatus,
        known_at: Timestamp,
        source: ReleaseSource,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            fiscal_period_end,
            date,
            timing,
            status,
            known_at,
            source,
        }
    }

    /// The release this record describes: two records with the same key describe the same
    /// release. Which one supersedes the other is set out in [`EarningsStore`]'s contract.
    pub fn key(&self) -> EarningsKey {
        EarningsKey::new(self.symbol.clone(), self.fiscal_period_end)
    }
}

/// The identity of one earnings release: the issuer and the fiscal period it reports, named by
/// the calendar month end nearest the period's last day. See
/// ["Identity and revisions"](self#identity-and-revisions).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "KeyFields")]
pub struct EarningsKey {
    symbol: SmolStr,
    period: Date,
}

impl EarningsKey {
    /// The release of `symbol`'s results for the fiscal period whose last day is
    /// `fiscal_period_end`, exact or already rounded to a month end.
    pub fn new(symbol: impl Into<SmolStr>, fiscal_period_end: Date) -> Self {
        Self {
            symbol: symbol.into(),
            period: nearest_month_end(fiscal_period_end),
        }
    }

    /// The issuer's ticker symbol.
    pub fn symbol(&self) -> &SmolStr {
        &self.symbol
    }

    /// The month end nearest the fiscal period's last day, which names the period.
    pub fn period(&self) -> Date {
        self.period
    }
}

/// A deserialized key's fields, normalised on the way in so a stored key cannot hold a period
/// that is not a month end.
#[derive(Deserialize)]
struct KeyFields {
    symbol: SmolStr,
    period: Date,
}

impl From<KeyFields> for EarningsKey {
    fn from(fields: KeyFields) -> Self {
        Self::new(fields.symbol, fields.period)
    }
}

/// The calendar month end nearest `date`: the end of `date`'s own month, or of the month before
/// if that is closer (on a tie, its own).
///
/// It names a fiscal period whatever day a provider gives as its end. An issuer whose fiscal year
/// has 52 or 53 weeks ends each period on a fixed weekday: the last one in a month, up to six days
/// before the month ends, or the one nearest the month end, up to three days either side. All of
/// these, and the month end itself, map to the same month end:
///
/// ```
/// use rustrade_data::earnings::nearest_month_end;
///
/// let day = jiff::civil::date;
/// assert_eq!(nearest_month_end(day(2026, 9, 26)), day(2026, 9, 30)); // a Saturday, 4 days early
/// assert_eq!(nearest_month_end(day(2019, 9, 1)), day(2019, 8, 31)); // a Sunday, 1 day late
/// assert_eq!(nearest_month_end(day(2026, 9, 30)), day(2026, 9, 30));
/// ```
pub fn nearest_month_end(date: Date) -> Date {
    let first_of_month = date.first_of_month();
    let previous_end = first_of_month.yesterday().unwrap_or(first_of_month);
    let own_end = date.last_of_month();
    if (own_end - date).get_days() <= (date - previous_end).get_days() {
        own_end
    } else {
        previous_end
    }
}

/// When in the trading day of its [`date`](EarningsRelease::date) a release came, relative to the
/// regular session of the issuer's listing exchange.
///
/// It decides which session's prices first reflect the release: the same session's for
/// [`BeforeOpen`](Self::BeforeOpen), the next session's for [`AfterClose`](Self::AfterClose).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReleaseTiming {
    /// Before the regular session opens.
    BeforeOpen,
    /// During the regular session.
    DuringSession,
    /// After the regular session closes. From
    /// [`from_session_calendar`](Self::from_session_calendar), also at any time on a day with no
    /// session: the next session is the first to reflect it.
    AfterClose,
    /// The provider does not say.
    Unknown,
}

/// The regular session of the US equity exchanges, New York time.
pub(crate) const US_SESSION_OPEN: Time = jiff::civil::time(9, 30, 0, 0);
const US_SESSION_CLOSE: Time = jiff::civil::time(16, 0, 0, 0);

impl ReleaseTiming {
    /// Where a New York time of day falls against the US regular session, 09:30 to 16:00: before
    /// 09:30 is [`BeforeOpen`](Self::BeforeOpen), from 09:30 and before 16:00
    /// [`DuringSession`](Self::DuringSession), from 16:00 [`AfterClose`](Self::AfterClose).
    ///
    /// For issuers listed on a US exchange only: other exchanges' sessions are not known here.
    ///
    /// The rule the SEC EDGAR reader times its releases by when it has no session calendar. Use it
    /// for releases from other sources that are merged with those, so both sources give a release
    /// the same first session. If the reader has a calendar, time the others with
    /// [`from_session_calendar`](Self::from_session_calendar) and that same calendar.
    ///
    /// Convert the release's instant to New York's wall clock first, as below with
    /// `rustrade_instrument::zone::new_york()`.
    ///
    /// The day is not known here. On a day the session closes early, a release after the early
    /// close but before 16:00 reads as [`DuringSession`](Self::DuringSession), and so does one
    /// between 09:30 and 16:00 on a weekend or a holiday.
    /// [`from_session_calendar`](Self::from_session_calendar) gets these right.
    ///
    /// ```
    /// use jiff::{Timestamp, civil::time};
    /// use rustrade_data::earnings::ReleaseTiming;
    /// use rustrade_instrument::zone;
    ///
    /// let timing = |h, m| ReleaseTiming::from_new_york_time(time(h, m, 0, 0));
    /// assert_eq!(timing(8, 0), ReleaseTiming::BeforeOpen);
    /// assert_eq!(timing(9, 30), ReleaseTiming::DuringSession);
    /// assert_eq!(timing(16, 5), ReleaseTiming::AfterClose);
    ///
    /// // 21:05 UTC on 2026-01-28 is 16:05 in New York (EST, UTC-5).
    /// let released: Timestamp = "2026-01-28T21:05:00Z".parse().unwrap();
    /// let local = zone::new_york().to_datetime(released).time();
    /// assert_eq!(ReleaseTiming::from_new_york_time(local), ReleaseTiming::AfterClose);
    /// ```
    pub fn from_new_york_time(time: Time) -> Self {
        if time < US_SESSION_OPEN {
            Self::BeforeOpen
        } else if time < US_SESSION_CLOSE {
            Self::DuringSession
        } else {
            Self::AfterClose
        }
    }

    /// Where `released` falls against the session `calendar` gives for its day, the date in the
    /// calendar's own [`zone`](SessionCalendar::zone): before that session's open is
    /// [`BeforeOpen`](Self::BeforeOpen), from the open and before the close
    /// [`DuringSession`](Self::DuringSession), from the close [`AfterClose`](Self::AfterClose).
    /// On a day with no session it is [`AfterClose`](Self::AfterClose) at any time, since the next
    /// session is the first to reflect the release.
    ///
    /// Early closes and holidays count as far as the calendar knows them: a
    /// [`DailySession`](rustrade_instrument::calendar::DailySession) with no dates listed answers
    /// a regular session on every weekday.
    ///
    /// Give it the regular session of the issuer's listing exchange. A calendar whose sessions
    /// open on the evening before their date, as futures sessions do, does not fit: an evening
    /// release is timed against the session of its own date, which has closed, not against the
    /// one just opened.
    ///
    /// # Errors
    /// - The calendar's [`CalendarError`] if it cannot say what session the day has, such as
    ///   [`CalendarError::OutOfRange`] for a day outside the dates it knows.
    /// - [`CalendarError::Inconsistent`] if it answers with a session dated another day.
    ///
    /// ```
    /// use jiff::{Timestamp, civil::{date, time}};
    /// use rustrade_data::earnings::ReleaseTiming;
    /// use rustrade_instrument::{calendar::{DailySession, SessionDates}, zone};
    ///
    /// // Thanksgiving 2026 is a holiday, and the day after it closes at 13:00.
    /// let calendar = DailySession::new(time(9, 30, 0, 0), time(16, 0, 0, 0), zone::new_york().clone())
    ///     .unwrap()
    ///     .with_dates(
    ///         SessionDates::new([date(2026, 11, 26)], [date(2026, 11, 27)]).unwrap(),
    ///         Some(time(13, 0, 0, 0)),
    ///     )
    ///     .unwrap();
    /// let timing = |at: &str| {
    ///     ReleaseTiming::from_session_calendar(at.parse::<Timestamp>().unwrap(), &calendar).unwrap()
    /// };
    /// // 14:00 in New York (EST, UTC-5): in the session on Wednesday, after the close on Friday.
    /// assert_eq!(timing("2026-11-25T19:00:00Z"), ReleaseTiming::DuringSession);
    /// assert_eq!(timing("2026-11-27T19:00:00Z"), ReleaseTiming::AfterClose);
    /// // 08:00 on the holiday itself: Friday's session is the first to reflect it.
    /// assert_eq!(timing("2026-11-26T13:00:00Z"), ReleaseTiming::AfterClose);
    /// ```
    pub fn from_session_calendar(
        released: Timestamp,
        calendar: &dyn SessionCalendar,
    ) -> Result<Self, CalendarError> {
        let date = calendar.zone().to_datetime(released).date();
        let session = calendar.session_on(date)?;
        if let Some(session) = &session
            && session.date() != date
        {
            return Err(CalendarError::inconsistent(
                date,
                format!(
                    "asked for its session, it gave the one of {}",
                    session.date()
                ),
            ));
        }
        Ok(match session {
            Some(session) if released < session.open() => Self::BeforeOpen,
            Some(session) if released < session.close() => Self::DuringSession,
            _ => Self::AfterClose,
        })
    }
}

/// How certain a release's date is.
///
/// `#[non_exhaustive]`: providers' calendars may need statuses added without a major-version bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ReleaseStatus {
    /// The release has happened on this date.
    Reported,
    /// The issuer has announced this date for a coming release.
    Confirmed,
    /// A coming date estimated by the provider, not announced by the issuer.
    Projected,
    /// The issuer has postponed the release from this date.
    Postponed,
    /// The issuer has canceled the release planned for this date.
    Canceled,
    /// The provider does not say whether the date is announced or estimated.
    Unknown,
}

/// Where an [`EarningsRelease`] came from.
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`ReleaseSource::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ReleaseSource {
    /// The provider that reported the record.
    pub provider: EarningsProvider,
    /// The provider's own identifier for the record, where it has one (for SEC EDGAR, the
    /// filing's accession number).
    pub record_id: Option<SmolStr>,
    /// When the provider last changed the record, where it says.
    pub updated_at: Option<Timestamp>,
    /// When this library fetched the record.
    pub observed_at: Timestamp,
}

impl ReleaseSource {
    /// A record from `provider`, fetched at `observed_at`, with no record identifier or update
    /// time.
    pub fn new(provider: EarningsProvider, observed_at: Timestamp) -> Self {
        Self {
            provider,
            record_id: None,
            updated_at: None,
            observed_at,
        }
    }

    /// With the provider's own identifier for the record.
    pub fn with_record_id(self, record_id: impl Into<SmolStr>) -> Self {
        Self {
            record_id: Some(record_id.into()),
            ..self
        }
    }

    /// With the time the provider last changed the record.
    pub fn with_updated_at(self, updated_at: Timestamp) -> Self {
        Self {
            updated_at: Some(updated_at),
            ..self
        }
    }
}

/// A provider of [`EarningsRelease`]s.
///
/// `#[non_exhaustive]`: providers may be added without a major-version bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum EarningsProvider {
    /// The SEC's EDGAR filings: past releases, from the 8-K filings that furnish them.
    SecEdgar,
    /// Alpha Vantage: its earnings calendar of coming releases, and its earnings history.
    AlphaVantage,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn the_us_session_bounds_split_the_day() {
        let at = |h, m, s| jiff::civil::time(h, m, s, 0);
        let timing = ReleaseTiming::from_new_york_time;
        assert_eq!(timing(at(0, 0, 0)), ReleaseTiming::BeforeOpen);
        assert_eq!(timing(at(9, 29, 59)), ReleaseTiming::BeforeOpen);
        assert_eq!(timing(at(9, 30, 0)), ReleaseTiming::DuringSession);
        assert_eq!(timing(at(15, 59, 59)), ReleaseTiming::DuringSession);
        assert_eq!(timing(at(16, 0, 0)), ReleaseTiming::AfterClose);
        assert_eq!(timing(at(23, 59, 59)), ReleaseTiming::AfterClose);
    }

    /// Bounds to the second on a regular day, an early close, a holiday and a weekend, in winter
    /// and summer time.
    #[test]
    fn a_calendar_times_a_release_against_its_own_days_session() {
        use ReleaseTiming::{AfterClose, BeforeOpen, DuringSession};
        use rustrade_instrument::{
            calendar::{DailySession, SessionDates},
            zone,
        };

        let (day, time) = (jiff::civil::date, jiff::civil::time);
        let calendar =
            DailySession::new(US_SESSION_OPEN, US_SESSION_CLOSE, zone::new_york().clone())
                .unwrap()
                .with_dates(
                    SessionDates::new([day(2026, 11, 26)], [day(2026, 11, 27)]).unwrap(),
                    Some(time(13, 0, 0, 0)),
                )
                .unwrap();
        for (date, h, m, s, expected) in [
            (day(2026, 7, 15), 0, 0, 0, BeforeOpen),
            (day(2026, 7, 15), 9, 29, 59, BeforeOpen),
            (day(2026, 7, 15), 9, 30, 0, DuringSession),
            (day(2026, 7, 15), 15, 59, 59, DuringSession),
            (day(2026, 7, 15), 16, 0, 0, AfterClose),
            // Already the next day in UTC.
            (day(2026, 7, 15), 23, 59, 59, AfterClose),
            // The early close.
            (day(2026, 11, 27), 9, 29, 59, BeforeOpen),
            (day(2026, 11, 27), 12, 59, 59, DuringSession),
            (day(2026, 11, 27), 13, 0, 0, AfterClose),
            (day(2026, 11, 27), 15, 0, 0, AfterClose),
            // A holiday and a Saturday have no session.
            (day(2026, 11, 26), 8, 0, 0, AfterClose),
            (day(2026, 11, 26), 12, 0, 0, AfterClose),
            (day(2026, 11, 28), 8, 0, 0, AfterClose),
            (day(2026, 11, 28), 12, 0, 0, AfterClose),
        ] {
            let local = date.at(h, m, s, 0);
            let released = zone::new_york().to_timestamp(local).unwrap();
            assert_eq!(
                ReleaseTiming::from_session_calendar(released, &calendar),
                Ok(expected),
                "{local}"
            );
        }
    }

    /// A calendar that answers with another day's session is reported, not trusted.
    #[test]
    fn a_session_of_another_day_is_an_error() {
        use rustrade_instrument::{
            calendar::{DailySession, Session},
            zone,
        };

        #[derive(Debug)]
        struct NextDay(DailySession);
        impl SessionCalendar for NextDay {
            fn zone(&self) -> &jiff::tz::TimeZone {
                self.0.zone()
            }
            fn session_on(&self, date: Date) -> Result<Option<Session>, CalendarError> {
                self.0.session_on(date.tomorrow().unwrap())
            }
        }

        let calendar = NextDay(
            DailySession::new(US_SESSION_OPEN, US_SESSION_CLOSE, zone::new_york().clone()).unwrap(),
        );
        let timed = ReleaseTiming::from_session_calendar(
            "2026-07-15T16:00:00Z".parse().unwrap(),
            &calendar,
        );
        assert!(
            matches!(&timed, Err(CalendarError::Inconsistent { date, .. })
                if *date == jiff::civil::date(2026, 7, 15)),
            "{timed:?}"
        );
    }

    fn release(period_end: Date, known_at: Timestamp) -> EarningsRelease {
        EarningsRelease::new(
            "XYZ",
            period_end,
            jiff::civil::date(2026, 1, 28),
            ReleaseTiming::AfterClose,
            ReleaseStatus::Confirmed,
            known_at,
            ReleaseSource::new(EarningsProvider::SecEdgar, known_at),
        )
    }

    #[test]
    fn an_exact_period_end_and_its_month_end_make_the_same_key() {
        let day = jiff::civil::date;
        let exact = release(
            day(2026, 9, 26),
            "2026-10-30T00:00:00Z".parse::<jiff::Timestamp>().unwrap(),
        );
        let rounded = release(
            day(2026, 9, 30),
            "2026-10-31T00:00:00Z".parse::<jiff::Timestamp>().unwrap(),
        );
        assert_eq!(exact.key(), rounded.key());
        assert_eq!(exact.key().period(), day(2026, 9, 30));
        assert_eq!(exact.fiscal_period_end, day(2026, 9, 26));
    }

    #[test]
    fn the_nearest_month_end_rounds_either_way_and_across_a_year() {
        let day = jiff::civil::date;
        let cases = [
            (day(2026, 9, 26), day(2026, 9, 30)),
            (day(2026, 9, 24), day(2026, 9, 30)),
            (day(2019, 9, 1), day(2019, 8, 31)),
            (day(2026, 1, 3), day(2025, 12, 31)),
            (day(2025, 12, 27), day(2025, 12, 31)),
            (day(2026, 2, 28), day(2026, 2, 28)),
            (day(2024, 2, 29), day(2024, 2, 29)),
            (day(2024, 3, 2), day(2024, 2, 29)),
            (day(2024, 2, 26), day(2024, 2, 29)),
            // February's length moves its midpoint. 15 Feb 2024 is 15 days after 31 Jan and 14
            // before 29 Feb, so it rounds to 29 Feb; 14 Feb is 14 and 15, so it rounds back to
            // 31 Jan. In 2023, 14 Feb is 14 from each end, a tie that goes to its own month.
            (day(2024, 2, 15), day(2024, 2, 29)),
            (day(2024, 2, 14), day(2024, 1, 31)),
            (day(2023, 2, 14), day(2023, 2, 28)),
            (day(2026, 3, 1), day(2026, 2, 28)),
            // The middle of a month: 14 days after the previous end, 16 before its own.
            (day(2026, 4, 14), day(2026, 3, 31)),
            // A tie (15 days each way) goes to its own month.
            (day(2026, 4, 15), day(2026, 4, 30)),
            (day(2026, 4, 16), day(2026, 4, 30)),
        ];
        for (date, expected) in cases {
            assert_eq!(nearest_month_end(date), expected, "{date}");
        }
    }

    #[test]
    fn a_deserialized_key_is_normalised() {
        let key: EarningsKey =
            serde_json::from_str(r#"{"symbol":"XYZ","period":"2026-09-26"}"#).unwrap();
        assert_eq!(key, EarningsKey::new("XYZ", jiff::civil::date(2026, 9, 30)));
        let json = serde_json::to_string(&key).unwrap();
        assert_eq!(json, r#"{"symbol":"XYZ","period":"2026-09-30"}"#);
    }

    #[test]
    fn a_source_starts_without_an_id_or_update_time_and_takes_each_on_its_own() {
        let observed_at = "2026-01-02T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let updated_at = "2026-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let source = ReleaseSource::new(EarningsProvider::SecEdgar, observed_at);
        assert_eq!(
            (source.provider, source.record_id.clone(), source.updated_at),
            (EarningsProvider::SecEdgar, None, None)
        );
        assert_eq!(source.observed_at, observed_at);

        let with_id = source.clone().with_record_id("A-1");
        assert_eq!(with_id.record_id.as_deref(), Some("A-1"));
        assert_eq!(with_id.updated_at, None);

        let with_both = with_id.with_updated_at(updated_at);
        assert_eq!(with_both.record_id.as_deref(), Some("A-1"));
        assert_eq!(with_both.updated_at, Some(updated_at));
        assert_eq!(with_both.observed_at, observed_at);
    }

    #[test]
    fn the_key_is_the_symbol_and_the_period_end_whatever_the_date_or_known_at() {
        let period_end = jiff::civil::date(2025, 12, 31);
        let first = release(
            period_end,
            "2026-01-02T00:00:00Z".parse::<jiff::Timestamp>().unwrap(),
        );
        let mut moved = release(
            period_end,
            "2026-01-09T00:00:00Z".parse::<jiff::Timestamp>().unwrap(),
        );
        moved.date = jiff::civil::date(2026, 1, 29);
        assert_eq!(first.key(), moved.key());
        assert_eq!(first.key(), EarningsKey::new("XYZ", period_end));
        assert_eq!(first.key().symbol(), "XYZ");
        assert_eq!(first.key().period(), period_end);

        let next_quarter = release(
            jiff::civil::date(2026, 3, 31),
            "2026-01-02T00:00:00Z".parse::<jiff::Timestamp>().unwrap(),
        );
        assert_ne!(first.key(), next_quarter.key());
    }
}
