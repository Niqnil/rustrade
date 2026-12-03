//! Conversions between [`time::OffsetDateTime`] and [`jiff::Timestamp`].
//!
//! The IBKR and Databento client libraries speak `time`; every timestamp this crate exposes is a
//! [`jiff::Timestamp`]. Each crossing between the two goes through this module, so the rule for an
//! instant one side cannot represent is written once.

use jiff::Timestamp;
use time::OffsetDateTime;

/// The instant of `time`, to the nanosecond; `None` if [`Timestamp`] cannot represent it (an
/// `OffsetDateTime` built with `time`'s `large-dates` feature can reach past year 9999).
///
/// The offset is dropped, not applied twice: an `OffsetDateTime` names one instant whatever its
/// offset, and the instant is what is kept.
#[cfg(feature = "ibkr")]
pub(crate) fn utc_from_offset(time: OffsetDateTime) -> Option<Timestamp> {
    // Whole seconds (floored) and the non-negative nanoseconds after them, in `i64`/`i32`: this
    // runs per live tick, so it avoids the `i128` division of a nanosecond count. `Timestamp::new`
    // balances a negative second with positive nanoseconds.
    let nanos = i32::try_from(time.nanosecond()).ok()?;
    Timestamp::new(time.unix_timestamp(), nanos).ok()
}

/// `time` as an [`OffsetDateTime`] at UTC, to the nanosecond.
///
/// Never fails: a [`Timestamp`] spans years -9999 to 9999, which is the range `OffsetDateTime`
/// holds without `time`'s `large-dates` feature, and that feature only widens it.
#[cfg(any(feature = "databento", feature = "ibkr"))]
pub(crate) fn offset_from_utc(time: Timestamp) -> OffsetDateTime {
    // A Timestamp's range is inside OffsetDateTime's, so the conversion cannot fail.
    #[allow(clippy::expect_used)]
    OffsetDateTime::from_unix_timestamp_nanos(time.as_nanosecond())
        .expect("a Timestamp is within the range of an OffsetDateTime")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use time::macros::datetime;

    fn ts(seconds: i64, nanos: i32) -> Option<Timestamp> {
        Timestamp::new(seconds, nanos).ok()
    }

    #[cfg(feature = "ibkr")]
    #[test]
    fn an_offset_date_time_keeps_its_nanoseconds() {
        assert_eq!(
            utc_from_offset(datetime!(2026-05-04 14:30:00.123_456_789 UTC)),
            ts(1_777_905_000, 123_456_789)
        );
    }

    #[cfg(feature = "ibkr")]
    #[test]
    fn an_offset_names_the_same_instant() {
        assert_eq!(
            utc_from_offset(datetime!(2026-05-04 10:30:00 -04:00)),
            ts(1_777_905_000, 0)
        );
    }

    #[cfg(any(feature = "databento", feature = "ibkr"))]
    #[test]
    fn a_utc_instant_keeps_its_nanoseconds() {
        let utc = ts(1_777_905_000, 123_456_789).unwrap();
        assert_eq!(
            offset_from_utc(utc),
            datetime!(2026-05-04 14:30:00.123_456_789 UTC)
        );
    }

    #[cfg(any(feature = "databento", feature = "ibkr"))]
    #[test]
    fn an_instant_before_the_epoch_keeps_its_fraction() {
        // -0.25 s: the whole seconds round down and the fraction counts up from them.
        let utc = ts(-1, 750_000_000).unwrap();
        assert_eq!(offset_from_utc(utc), datetime!(1969-12-31 23:59:59.75 UTC));
    }

    #[cfg(feature = "ibkr")]
    #[test]
    fn an_offset_date_time_before_the_epoch_keeps_its_fraction() {
        // `time` gives -1 s and 750 ms after it; the instant is 0.25 s before the epoch.
        assert_eq!(
            utc_from_offset(datetime!(1969-12-31 23:59:59.75 UTC)),
            Some(Timestamp::from_millisecond(-250).unwrap())
        );
        assert_eq!(
            utc_from_offset(datetime!(1969-12-31 18:59:59.75 -05:00)),
            Some(Timestamp::from_millisecond(-250).unwrap())
        );
    }

    /// 1677-09-21 to 2262-04-11 is all an `i64` count of nanoseconds holds, which is where the
    /// Databento client's own conversion from a calendar-time crate's instant panics.
    #[cfg(any(feature = "databento", feature = "ibkr"))]
    #[test]
    fn instants_outside_the_nanosecond_range_of_an_i64_still_convert() {
        assert_eq!(
            offset_from_utc(ts(-10_000_000_000, 0).unwrap()),
            datetime!(1653-02-10 06:13:20 UTC)
        );
        assert_eq!(
            offset_from_utc(ts(10_000_000_000, 0).unwrap()),
            datetime!(2286-11-20 17:46:40 UTC)
        );
    }

    /// The ends of a `Timestamp`'s range are inside `OffsetDateTime`'s, so the conversion has no
    /// failing case.
    #[cfg(any(feature = "databento", feature = "ibkr"))]
    #[test]
    fn the_ends_of_the_timestamp_range_convert() {
        assert_eq!(
            offset_from_utc(Timestamp::MAX),
            datetime!(9999-12-30 22:00:00.999_999_999 UTC)
        );
        assert_eq!(
            offset_from_utc(Timestamp::MIN),
            datetime!(-9999-01-02 01:59:59 UTC)
        );
    }

    /// An `OffsetDateTime` past the end of a `Timestamp`'s range has no `Timestamp`.
    #[cfg(feature = "ibkr")]
    #[test]
    fn an_offset_date_time_past_the_timestamp_range_has_no_timestamp() {
        assert_eq!(
            utc_from_offset(datetime!(9999-12-30 22:00:00.999_999_999 UTC)),
            Some(Timestamp::MAX)
        );
        assert_eq!(utc_from_offset(datetime!(9999-12-30 22:00:01 UTC)), None);
        assert_eq!(utc_from_offset(datetime!(9999-12-31 23:59:59 UTC)), None);
    }
}
