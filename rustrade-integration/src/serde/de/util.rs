/// Determine the `DateTime<Utc>` from the provided `Duration` since the epoch.
pub fn datetime_utc_from_epoch_duration(
    duration: std::time::Duration,
) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from(std::time::UNIX_EPOCH + duration)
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
pub fn de_u64_epoch_ms_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    serde::de::Deserialize::deserialize(deserializer).map(|epoch_ms| {
        datetime_utc_from_epoch_duration(std::time::Duration::from_millis(epoch_ms))
    })
}

/// Deserialise a &str "u64" milliseconds value as `DateTime<Utc>`.
pub fn de_str_u64_epoch_ms_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str(deserializer).map(|epoch_ms| {
        datetime_utc_from_epoch_duration(std::time::Duration::from_millis(epoch_ms))
    })
}

/// Deserialise a &str "f64" milliseconds value as `DateTime<Utc>`.
// cast_sign_loss: guard below ensures epoch_ms >= 0.0
// cast_possible_truncation: f64 as u64 saturates per Rust 1.45+; sub-ms precision discarded intentionally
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
        Ok(datetime_utc_from_epoch_duration(
            std::time::Duration::from_millis(epoch_ms as u64),
        ))
    })
}

/// Deserialise a &str "f64" seconds value as `DateTime<Utc>`.
pub fn de_str_f64_epoch_s_as_datetime_utc<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str(deserializer).and_then(|epoch_s: f64| {
        if !epoch_s.is_finite() || epoch_s < 0.0 {
            return Err(serde::de::Error::custom(format!(
                "invalid epoch_s: {epoch_s}"
            )));
        }
        Ok(datetime_utc_from_epoch_duration(
            std::time::Duration::from_secs_f64(epoch_s),
        ))
    })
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
    struct StrF64S(#[serde(deserialize_with = "de_str_f64_epoch_s_as_datetime_utc")] DateTime<Utc>);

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
            datetime_utc_from_epoch_duration(std::time::Duration::new(1_661_978_265, 280_067_001)),
            at("2022-08-31T20:37:45.280067001Z")
        );
        assert_eq!(
            datetime_utc_from_epoch_duration(std::time::Duration::ZERO),
            DateTime::UNIX_EPOCH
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
    fn fractional_seconds_in_a_string_read_to_within_a_microsecond() {
        // The string is read as an `f64`, whose spacing near 1.66e9 is about 0.24 µs, so the last
        // microsecond digit may not survive: this reads as ...280066 µs.
        let time = read!(StrF64S, r#""1661978265.280067""#).unwrap();
        let error = (time - at("2022-08-31T20:37:45.280067Z"))
            .num_nanoseconds()
            .unwrap();
        assert!(error.abs() < 1_000, "{time}");
        assert_eq!(
            read!(StrF64S, r#""1661978265""#).unwrap(),
            at("2022-08-31T20:37:45Z")
        );
        for refused in [r#""-1""#, r#""NaN""#, r#""inf""#, "1661978265.280067"] {
            assert!(read!(StrF64S, refused).is_err(), "{refused}");
        }
    }
}
