//! New York wall-clock times, for the providers that report US market times without an offset.

#[cfg(any(feature = "us-treasury", feature = "cboe"))]
use jiff::civil::Date;
use jiff::{Timestamp, civil::DateTime, tz::AmbiguousOffset};
use rustrade_instrument::zone;

/// The UTC instant of a New York wall-clock time.
///
/// - **The repeated hour** (the first Sunday of November, 01:00 to 02:00 happens twice): the
///   **earlier** instant, still on daylight time.
/// - **The skipped hour** (the second Sunday of March, 02:00 to 03:00 does not exist): `None`,
///   rather than a shifted time.
/// - A wall-clock time whose instant is outside [`Timestamp`]'s range (years -9999 to 9999): `None`.
#[inline]
pub(crate) fn to_utc(local: DateTime) -> Option<Timestamp> {
    let ambiguous = zone::new_york().to_ambiguous_timestamp(local);
    match ambiguous.offset() {
        AmbiguousOffset::Unambiguous { .. } | AmbiguousOffset::Fold { .. } => {
            ambiguous.earlier().ok()
        }
        AmbiguousOffset::Gap { .. } => None,
    }
}

/// The New York wall-clock time of an instant.
#[cfg(feature = "sec-edgar")]
pub(crate) fn wall_clock(at: Timestamp) -> DateTime {
    zone::new_york().to_datetime(at)
}

/// 00:00 New York on the day after `date`: the end of `date` there. `None` past the last date
/// [`Timestamp`] can hold.
#[cfg(any(feature = "us-treasury", feature = "cboe"))]
pub(crate) fn end_of_day(date: Date) -> Option<Timestamp> {
    date.tomorrow()
        .ok()
        .and_then(|next| to_utc(next.at(0, 0, 0, 0)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;

    fn local(y: i16, m: i8, d: i8, h: i8, min: i8) -> DateTime {
        date(y, m, d).at(h, min, 0, 0)
    }

    fn utc(y: i16, m: i8, d: i8, h: i8, min: i8) -> Timestamp {
        jiff::tz::Offset::UTC
            .to_timestamp(date(y, m, d).at(h, min, 0, 0))
            .unwrap()
    }

    #[test]
    fn winter_and_summer_times_take_their_own_offsets() {
        assert_eq!(
            to_utc(local(2026, 1, 15, 16, 30)),
            Some(utc(2026, 1, 15, 21, 30))
        );
        assert_eq!(
            to_utc(local(2026, 7, 15, 16, 30)),
            Some(utc(2026, 7, 15, 20, 30))
        );
    }

    #[test]
    fn the_repeated_hour_is_the_earlier_instant() {
        // 2026-11-01 01:30 happens on daylight time (UTC-4), then on standard time (UTC-5).
        assert_eq!(
            to_utc(local(2026, 11, 1, 1, 30)),
            Some(utc(2026, 11, 1, 5, 30))
        );
    }

    #[cfg(any(feature = "us-treasury", feature = "cboe"))]
    #[test]
    fn a_day_ends_at_midnight_new_york_on_the_next() {
        assert_eq!(end_of_day(date(2026, 12, 1)), Some(utc(2026, 12, 2, 5, 0)));
        assert_eq!(end_of_day(date(2026, 7, 1)), Some(utc(2026, 7, 2, 4, 0)));
        assert_eq!(end_of_day(jiff::civil::Date::MAX), None);
    }

    #[cfg(feature = "sec-edgar")]
    #[test]
    fn an_instant_reads_as_its_new_york_wall_clock() {
        assert_eq!(
            wall_clock(utc(2026, 1, 15, 21, 30)),
            local(2026, 1, 15, 16, 30)
        );
        assert_eq!(
            wall_clock(utc(2026, 7, 15, 20, 30)),
            local(2026, 7, 15, 16, 30)
        );
        // Late evening New York is the next day in UTC.
        assert_eq!(
            wall_clock(utc(2026, 7, 18, 0, 30)),
            local(2026, 7, 17, 20, 30)
        );
        // Both instants of the repeated hour read 01:30.
        assert_eq!(
            wall_clock(utc(2026, 11, 1, 5, 30)),
            local(2026, 11, 1, 1, 30)
        );
        assert_eq!(
            wall_clock(utc(2026, 11, 1, 6, 30)),
            local(2026, 11, 1, 1, 30)
        );
    }

    #[test]
    fn the_skipped_hour_has_no_instant() {
        assert_eq!(to_utc(local(2026, 3, 8, 2, 30)), None);
        assert_eq!(to_utc(local(2026, 3, 8, 3, 0)), Some(utc(2026, 3, 8, 7, 0)));
    }
}
