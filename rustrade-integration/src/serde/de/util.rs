/// Determine the `DateTime<Utc>` from the provided `Duration` since the epoch.
///
/// Returns `None` when the instant is past the latest one `DateTime<Utc>` can hold.
pub fn datetime_utc_from_epoch_duration(
    duration: std::time::Duration,
) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::from_timestamp(
        i64::try_from(duration.as_secs()).ok()?,
        duration.subsec_nanos(),
    )
}

/// Deserialise a `String` as the desired type.
pub fn de_str<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::de::Deserializer<'de>,
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let data: &str = serde::de::Deserialize::deserialize(deserializer)?;
    data.parse::<T>().map_err(serde::de::Error::custom)
}

/// Deserialise a `u64` milliseconds value as `DateTime<Utc>`.
///
/// A value past the latest instant `DateTime<Utc>` can hold is refused with an error.
pub fn de_u64_epoch_ms_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    serde::de::Deserialize::deserialize(deserializer).and_then(epoch_ms_as_datetime_utc)
}

/// Deserialise a &str "u64" milliseconds value as `DateTime<Utc>`.
///
/// A value past the latest instant `DateTime<Utc>` can hold is refused with an error.
pub fn de_str_u64_epoch_ms_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str(deserializer).and_then(epoch_ms_as_datetime_utc)
}

/// Deserialise a &str "f64" milliseconds value as `DateTime<Utc>`.
///
/// The fraction of a millisecond is dropped. A negative, non-finite or out-of-range value is
/// refused with an error.
// cast_sign_loss: guard below ensures epoch_ms >= 0.0
// cast_possible_truncation: f64 as u64 saturates per Rust 1.45+, and a saturated value is past the
// range of DateTime<Utc>, so it is refused below; sub-ms precision discarded intentionally
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub fn de_str_f64_epoch_ms_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str(deserializer).and_then(|epoch_ms: f64| {
        if !epoch_ms.is_finite() || epoch_ms < 0.0 {
            return Err(serde::de::Error::custom(format!(
                "invalid epoch_ms: {epoch_ms}"
            )));
        }
        epoch_ms_as_datetime_utc(epoch_ms as u64)
    })
}

/// Deserialise a &str decimal seconds value, such as `"1661978265.280067"`, as `DateTime<Utc>`.
///
/// The string must be ASCII digits with an optional fractional part (`"1661978265"`,
/// `"1661978265.5"`); a sign, an exponent or surrounding whitespace is refused. The decimal is
/// read exactly, so every fractional digit down to the nanosecond is kept; digits past the ninth
/// are dropped. A value past the latest instant `DateTime<Utc>` can hold is refused with an error.
pub fn de_str_decimal_epoch_s_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    let epoch_s: &str = serde::de::Deserialize::deserialize(deserializer)?;
    let (secs, nanos) = parse_decimal_epoch_s(epoch_s)
        .ok_or_else(|| serde::de::Error::custom(format!("invalid epoch_s: {epoch_s:?}")))?;
    datetime_utc_from_epoch_duration(std::time::Duration::new(secs, nanos))
        .ok_or_else(|| serde::de::Error::custom(format!("epoch_s out of range: {epoch_s}")))
}

/// The instant `epoch_ms` milliseconds after the epoch, or an error past `DateTime<Utc>`'s range.
fn epoch_ms_as_datetime_utc<E: serde::de::Error>(
    epoch_ms: u64,
) -> Result<chrono::DateTime<chrono::Utc>, E> {
    datetime_utc_from_epoch_duration(std::time::Duration::from_millis(epoch_ms))
        .ok_or_else(|| E::custom(format!("epoch_ms out of range: {epoch_ms}")))
}

/// Split a decimal seconds string into whole seconds and nanoseconds (below 10^9), without going
/// through a float. `None` unless it is ASCII digits with an optional `.` and fractional digits.
fn parse_decimal_epoch_s(epoch_s: &str) -> Option<(u64, u32)> {
    let (whole, fraction) = epoch_s.split_once('.').unwrap_or((epoch_s, ""));
    let all_digits = |digits: &str| digits.bytes().all(|byte| byte.is_ascii_digit());
    if !all_digits(whole) || !all_digits(fraction) {
        return None;
    }
    // An empty whole part (".5", "") fails here.
    let secs = whole.parse().ok()?;
    let nanos = fraction
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(9)
        .fold(0_u32, |nanos, digit| nanos * 10 + u32::from(digit - b'0'));
    Some((secs, nanos))
}

/// Assists deserialisation of sequences by attempting to extract & parse the next element in the
/// provided sequence.
///
/// A [`serde::de::Error`] is returned if the element does not exist, or it cannot
/// be deserialised into the `Target` type inferred.
///
/// Example sequence: ["20180.30000","0.00010000","1661978265.280067","s","l",""]
pub fn extract_next<'de, SeqAccessor, Target>(
    sequence: &mut SeqAccessor,
    name: &'static str,
) -> Result<Target, SeqAccessor::Error>
where
    SeqAccessor: serde::de::SeqAccess<'de>,
    Target: serde::de::DeserializeOwned,
{
    sequence
        .next_element::<Target>()?
        .ok_or_else(|| serde::de::Error::missing_field(name))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};

    // One wrapper per deserialiser, used through `deserialize_with` as the venue types do.
    #[derive(serde::Deserialize)]
    struct U64Ms(#[serde(deserialize_with = "de_u64_epoch_ms_as_datetime_utc")] DateTime<Utc>);
    #[derive(serde::Deserialize)]
    struct StrU64Ms(
        #[serde(deserialize_with = "de_str_u64_epoch_ms_as_datetime_utc")] DateTime<Utc>,
    );
    #[derive(serde::Deserialize)]
    struct StrF64Ms(
        #[serde(deserialize_with = "de_str_f64_epoch_ms_as_datetime_utc")] DateTime<Utc>,
    );
    #[derive(serde::Deserialize)]
    struct StrDecimalS(
        #[serde(deserialize_with = "de_str_decimal_epoch_s_as_datetime_utc")] DateTime<Utc>,
    );

    macro_rules! read {
        ($name:ident, $json:expr) => {
            serde_json::from_str::<$name>($json).map(|wrapped| wrapped.0)
        };
    }

    fn at(rfc_3339: &str) -> DateTime<Utc> {
        rfc_3339.parse().unwrap()
    }

    #[test]
    fn a_duration_since_the_epoch_is_that_instant_in_utc() {
        assert_eq!(
            datetime_utc_from_epoch_duration(std::time::Duration::new(1_661_978_265, 280_067_001))
                .unwrap(),
            at("2022-08-31T20:37:45.280067001Z")
        );
        assert_eq!(
            datetime_utc_from_epoch_duration(std::time::Duration::ZERO).unwrap(),
            DateTime::UNIX_EPOCH
        );
        // Past the latest instant a `DateTime<Utc>` can hold: `None`, not a panic.
        let last = DateTime::<Utc>::MAX_UTC;
        let last_s = u64::try_from(last.timestamp()).unwrap();
        assert_eq!(
            datetime_utc_from_epoch_duration(std::time::Duration::new(last_s, 999_999_999)),
            Some(last)
        );
        assert_eq!(
            datetime_utc_from_epoch_duration(std::time::Duration::new(last_s + 1, 0)),
            None
        );
        assert_eq!(
            datetime_utc_from_epoch_duration(std::time::Duration::MAX),
            None
        );
    }

    #[test]
    fn integer_milliseconds_read_as_that_instant() {
        assert_eq!(
            read!(U64Ms, "1661978265280").unwrap(),
            at("2022-08-31T20:37:45.280Z")
        );
        // Unsigned: an instant before the epoch is refused, as is a string.
        assert!(read!(U64Ms, "-1").is_err());
        assert!(read!(U64Ms, r#""1661978265280""#).is_err());
    }

    #[test]
    fn integer_milliseconds_in_a_string_read_as_that_instant() {
        assert_eq!(
            read!(StrU64Ms, r#""1661978265280""#).unwrap(),
            at("2022-08-31T20:37:45.280Z")
        );
        assert!(read!(StrU64Ms, "1661978265280").is_err());
        assert!(read!(StrU64Ms, r#""-1""#).is_err());
        assert!(read!(StrU64Ms, r#""1661978265280.5""#).is_err());
    }

    #[test]
    fn fractional_milliseconds_in_a_string_drop_the_fraction() {
        assert_eq!(
            read!(StrF64Ms, r#""1661978265280.9""#).unwrap(),
            at("2022-08-31T20:37:45.280Z")
        );
        assert_eq!(
            read!(StrF64Ms, r#""1661978265280""#).unwrap(),
            at("2022-08-31T20:37:45.280Z")
        );
        for refused in [r#""-1""#, r#""NaN""#, r#""inf""#, "1661978265280"] {
            assert!(read!(StrF64Ms, refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn fractional_seconds_in_a_string_read_exactly() {
        // Read as a decimal, not an `f64` (whose spacing near 1.66e9 is about 0.24 µs).
        assert_eq!(
            read!(StrDecimalS, r#""1661978265.280067""#).unwrap(),
            at("2022-08-31T20:37:45.280067Z")
        );
        assert_eq!(
            read!(StrDecimalS, r#""1661978265.123456789""#).unwrap(),
            at("2022-08-31T20:37:45.123456789Z")
        );
        assert_eq!(
            read!(StrDecimalS, r#""1661978265.5""#).unwrap(),
            at("2022-08-31T20:37:45.5Z")
        );
        assert_eq!(
            read!(StrDecimalS, r#""1661978265.""#).unwrap(),
            at("2022-08-31T20:37:45Z")
        );
        assert_eq!(
            read!(StrDecimalS, r#""1661978265""#).unwrap(),
            at("2022-08-31T20:37:45Z")
        );
        // Digits past the nanosecond are dropped, not rounded.
        assert_eq!(
            read!(StrDecimalS, r#""1661978265.1234567899""#).unwrap(),
            at("2022-08-31T20:37:45.123456789Z")
        );
        for refused in [
            r#""-1""#,
            r#""+1""#,
            r#""NaN""#,
            r#""inf""#,
            r#""1.6e9""#,
            r#"".5""#,
            r#""""#,
            r#"" 1""#,
            r#""1.2.3""#,
            r#""1.-2""#,
            "1661978265.280067",
        ] {
            assert!(read!(StrDecimalS, refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn an_instant_past_the_latest_datetime_is_refused_rather_than_a_panic() {
        let last = DateTime::<Utc>::MAX_UTC;
        let last_ms = last.timestamp_millis();
        let last_ms_time = DateTime::from_timestamp_millis(last_ms).unwrap();
        let past_ms = last_ms + 1;

        assert_eq!(read!(U64Ms, &last_ms.to_string()).unwrap(), last_ms_time);
        assert!(read!(U64Ms, &past_ms.to_string()).is_err());
        assert!(read!(U64Ms, &u64::MAX.to_string()).is_err());

        assert_eq!(
            read!(StrU64Ms, &format!(r#""{last_ms}""#)).unwrap(),
            last_ms_time
        );
        assert!(read!(StrU64Ms, &format!(r#""{past_ms}""#)).is_err());
        assert!(read!(StrU64Ms, &format!(r#""{}""#, u64::MAX)).is_err());

        assert_eq!(
            read!(StrF64Ms, &format!(r#""{last_ms}""#)).unwrap(),
            last_ms_time
        );
        for refused in ["1e30", "1e300", &format!("{past_ms}.0")] {
            assert!(
                read!(StrF64Ms, &format!(r#""{refused}""#)).is_err(),
                "{refused}"
            );
        }

        let last_s = last.timestamp();
        assert_eq!(
            read!(StrDecimalS, &format!(r#""{last_s}.999999999""#)).unwrap(),
            last
        );
        for refused in [
            format!("{}", last_s + 1),
            u64::MAX.to_string(),
            format!("{}0", u64::MAX),
            "9223372036854775808".to_string(), // i64::MAX + 1
        ] {
            assert!(
                read!(StrDecimalS, &format!(r#""{refused}""#)).is_err(),
                "{refused}"
            );
        }
    }
}
