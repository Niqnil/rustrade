//! Conversions between [`time::OffsetDateTime`] and [`DateTime<Utc>`](chrono::DateTime).
//!
//! The IBKR and Databento client libraries speak `time`; every timestamp this crate exposes is a
//! [`DateTime<Utc>`](chrono::DateTime). Each crossing between the two goes through this module,
//! so the rule for an instant one side cannot represent is written once.

use chrono::{DateTime, Utc};
use time::OffsetDateTime;

/// The UTC instant of `time`, to the nanosecond; `None` if [`DateTime<Utc>`] cannot represent it.
///
/// The offset is dropped, not applied twice: an `OffsetDateTime` names one instant whatever its
/// offset, and the instant is what is kept.
#[cfg(feature = "ibkr")]
pub(crate) fn utc_from_offset(time: OffsetDateTime) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(time.unix_timestamp(), time.nanosecond())
}

/// `time` as an [`OffsetDateTime`] at UTC, to the nanosecond; `None` if `OffsetDateTime` cannot
/// represent it: outside years -9999 to 9999, unless a build enables `time`'s `large-dates`
/// feature.
#[cfg(feature = "databento")]
pub(crate) fn offset_from_utc(time: DateTime<Utc>) -> Option<OffsetDateTime> {
    let nanos =
        i128::from(time.timestamp()) * 1_000_000_000 + i128::from(time.timestamp_subsec_nanos());
    OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use time::macros::datetime;

    #[cfg(feature = "ibkr")]
    #[test]
    fn an_offset_date_time_keeps_its_nanoseconds() {
        assert_eq!(
            utc_from_offset(datetime!(2026-05-04 14:30:00.123_456_789 UTC)),
            DateTime::from_timestamp(1_777_905_000, 123_456_789)
        );
    }

    #[cfg(feature = "ibkr")]
    #[test]
    fn an_offset_names_the_same_instant() {
        assert_eq!(
            utc_from_offset(datetime!(2026-05-04 10:30:00 -04:00)),
            DateTime::from_timestamp(1_777_905_000, 0)
        );
    }

    #[cfg(feature = "databento")]
    #[test]
    fn a_utc_instant_keeps_its_nanoseconds() {
        let utc = DateTime::from_timestamp(1_777_905_000, 123_456_789).unwrap();
        assert_eq!(
            offset_from_utc(utc),
            Some(datetime!(2026-05-04 14:30:00.123_456_789 UTC))
        );
    }

    #[cfg(feature = "databento")]
    #[test]
    fn an_instant_before_the_epoch_keeps_its_fraction() {
        // -0.25 s: the whole seconds round down and the fraction counts up from them.
        let utc = DateTime::from_timestamp(-1, 750_000_000).unwrap();
        assert_eq!(
            offset_from_utc(utc),
            Some(datetime!(1969-12-31 23:59:59.75 UTC))
        );
    }

    /// 1677-09-21 to 2262-04-11 is all an `i64` count of nanoseconds holds, which is where the
    /// Databento client's own conversion from `DateTime<Utc>` panics.
    #[cfg(feature = "databento")]
    #[test]
    fn instants_outside_the_nanosecond_range_of_an_i64_still_convert() {
        assert_eq!(
            offset_from_utc(DateTime::from_timestamp(-10_000_000_000, 0).unwrap()),
            Some(datetime!(1653-02-10 06:13:20 UTC))
        );
        assert_eq!(
            offset_from_utc(DateTime::from_timestamp(10_000_000_000, 0).unwrap()),
            Some(datetime!(2286-11-20 17:46:40 UTC))
        );
    }

    /// Holds while nothing in the build enables `time`'s `large-dates` feature, as nothing in this
    /// workspace does.
    #[cfg(feature = "databento")]
    #[test]
    fn an_instant_past_year_9999_has_no_offset_date_time() {
        assert_eq!(offset_from_utc(DateTime::<Utc>::MAX_UTC), None);
        assert_eq!(offset_from_utc(DateTime::<Utc>::MIN_UTC), None);
        // 9999-12-31T23:59:59.999999999Z, the last instant an `OffsetDateTime` holds.
        let last = DateTime::from_timestamp(253_402_300_799, 999_999_999).unwrap();
        assert_eq!(
            offset_from_utc(last),
            Some(datetime!(9999-12-31 23:59:59.999_999_999 UTC))
        );
        assert_eq!(
            offset_from_utc(last + chrono::TimeDelta::nanoseconds(1)),
            None
        );
    }
}
