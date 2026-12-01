//! New York wall-clock times, for the providers that report US market times without an offset.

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

    #[test]
    fn the_skipped_hour_has_no_instant() {
        assert_eq!(to_utc(local(2026, 3, 8, 2, 30)), None);
        assert_eq!(to_utc(local(2026, 3, 8, 3, 0)), Some(utc(2026, 3, 8, 7, 0)));
    }
}
