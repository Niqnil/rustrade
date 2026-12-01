//! Serde for a [`Timestamp`] as an integer count of milliseconds since the Unix epoch.
//!
//! `#[serde(with = "rustrade_instrument::epoch_millis")]`. An instant between two milliseconds is
//! written as the millisecond that holds it, so it rounds down, before 1970 as after: half a
//! millisecond before the epoch is `-1`. Reading accepts only an integer, never a float or a
//! string.

use jiff::Timestamp;
use serde::{Deserialize, Deserializer, Serializer, de};

/// Serialise `instant` as the millisecond that holds it.
///
/// # Errors
/// Only the serializer's own.
pub fn serialize<S: Serializer>(instant: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_i64(floor_millis(*instant))
}

/// Deserialise an integer count of milliseconds.
///
/// # Errors
/// If the value is not an integer, or is outside [`Timestamp`]'s range.
pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
    let millis = i64::deserialize(deserializer)?;
    Timestamp::from_millisecond(millis).map_err(de::Error::custom)
}

/// The millisecond that holds `instant`. `Timestamp::as_millisecond` truncates toward zero
/// instead, which moves an instant before 1970 later.
fn floor_millis(instant: Timestamp) -> i64 {
    let millis = instant.as_nanosecond().div_euclid(1_000_000);
    // ±10,000 years of milliseconds is about ±3.2e14, far inside `i64`.
    #[allow(clippy::cast_possible_truncation)]
    {
        millis as i64
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn rounds_down_on_both_sides_of_the_epoch_and_at_the_range_ends() {
        let at = |s: &str| floor_millis(s.parse::<Timestamp>().unwrap());
        assert_eq!(at("1970-01-01T00:00:00.0015Z"), 1);
        assert_eq!(at("1969-12-31T23:59:59.9995Z"), -1);
        assert_eq!(at("1969-12-31T23:59:59.999Z"), -1);
        assert_eq!(
            floor_millis(Timestamp::MAX),
            Timestamp::MAX.as_millisecond()
        );
        assert_eq!(
            floor_millis(Timestamp::MIN),
            Timestamp::MIN.as_millisecond()
        );
    }

    /// The last millisecond reads, and the one after it is refused rather than clamped. The
    /// latest `Timestamp` falls inside that millisecond, so the reader must accept a count whose
    /// whole-second part is the last second.
    #[test]
    fn reads_the_last_millisecond_and_refuses_the_one_after() {
        #[derive(serde::Deserialize)]
        struct Wrapper(#[serde(with = "super")] Timestamp);
        let read = |millis: i64| serde_json::from_str::<Wrapper>(&millis.to_string());

        let last = floor_millis(Timestamp::MAX);
        let instant = read(last).unwrap().0;
        assert_eq!(floor_millis(instant), last);
        assert!(Timestamp::MAX - instant < jiff::SignedDuration::from_millis(1));
        assert!(read(last + 1).is_err());
        assert_eq!(
            read(floor_millis(Timestamp::MIN)).unwrap().0,
            Timestamp::MIN
        );
    }
}
