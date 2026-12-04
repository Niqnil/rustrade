/// The [`Timestamp`](jiff::Timestamp) `duration` after the Unix epoch.
///
/// Returns `None` when the instant is past the latest one a `Timestamp` can hold
/// (`9999-12-30T22:00:00.999999999Z`).
pub fn timestamp_from_epoch_duration(duration: std::time::Duration) -> Option<jiff::Timestamp> {
    jiff::Timestamp::new(
        i64::try_from(duration.as_secs()).ok()?,
        i32::try_from(duration.subsec_nanos()).ok()?,
    )
    .ok()
}

/// Deserialise a string as the desired type, through its [`FromStr`](std::str::FromStr).
///
/// The string is parsed where the deserializer holds it, without a copy, whether it is borrowed
/// from the input, unescaped into a scratch buffer (a JSON string with an escape), or owned (read
/// from a [`serde_json::Value`] or a reader).
pub fn de_str<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::de::Deserializer<'de>,
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    de_str_with(deserializer, str::parse)
}

/// Deserialise a string and pass it to `parse`, wherever the deserializer holds it: borrowed from
/// the input, unescaped into a scratch buffer, or owned. Reading it as `&str` instead, as
/// `<&str as Deserialize>::deserialize` does, fails on the last two: a JSON string with an escape,
/// or one read from a [`serde_json::Value`] or a reader.
///
/// Use it inside a `deserialize_with` function to map a string to another type without a copy.
/// `parse` returns a `Result` so a refusal reaches the caller as a deserialisation error; a
/// mapping that cannot fail returns `Ok::<_, std::convert::Infallible>(..)`.
///
/// A string borrowed from the input is parsed after the deserializer returns it, as a plain `&str`
/// read would be, rather than inside the visitor, as the other two must be: parsed there, the
/// value would travel back through the deserializer's result, which measured slower.
///
/// # Errors
/// If the value is not a string, or `parse` refuses it (the error carries `parse`'s message).
pub fn de_str_with<'de, D, T, E>(
    deserializer: D,
    parse: impl Fn(&str) -> Result<T, E>,
) -> Result<T, D::Error>
where
    D: serde::de::Deserializer<'de>,
    E: std::fmt::Display,
{
    match deserializer.deserialize_str(ParseStr(&parse))? {
        HeldStr::Borrowed(value) => parse(value).map_err(serde::de::Error::custom),
        HeldStr::Parsed(value) => Ok(value),
    }
}

/// What [`ParseStr`] hands back: a string borrowed from the input, still to parse, or the value
/// parsed from a string the deserializer holds only for the call.
enum HeldStr<'de, T> {
    Borrowed(&'de str),
    Parsed(T),
}

/// The visitor of [`de_str_with`]: an unescaped or owned string reaches `visit_str` by default.
struct ParseStr<'a, F>(&'a F);

impl<'de, T, E, F> serde::de::Visitor<'de> for ParseStr<'_, F>
where
    E: std::fmt::Display,
    F: Fn(&str) -> Result<T, E>,
{
    type Value = HeldStr<'de, T>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a string")
    }

    fn visit_borrowed_str<Error: serde::de::Error>(
        self,
        value: &'de str,
    ) -> Result<Self::Value, Error> {
        Ok(HeldStr::Borrowed(value))
    }

    fn visit_str<Error: serde::de::Error>(self, value: &str) -> Result<Self::Value, Error> {
        (self.0)(value).map(HeldStr::Parsed).map_err(Error::custom)
    }
}

/// Deserialise a `u64` milliseconds value as a [`Timestamp`](jiff::Timestamp).
///
/// A value past the latest instant a `Timestamp` can hold is refused with an error.
pub fn de_u64_epoch_ms_as_timestamp<'de, D>(deserializer: D) -> Result<jiff::Timestamp, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    serde::de::Deserialize::deserialize(deserializer).and_then(epoch_ms_as_timestamp)
}

/// Deserialise a string "u64" milliseconds value as a [`Timestamp`](jiff::Timestamp).
///
/// A value past the latest instant a `Timestamp` can hold is refused with an error.
pub fn de_str_u64_epoch_ms_as_timestamp<'de, D>(
    deserializer: D,
) -> Result<jiff::Timestamp, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str(deserializer).and_then(epoch_ms_as_timestamp)
}

/// Deserialise a string "f64" milliseconds value as a [`Timestamp`](jiff::Timestamp).
///
/// The fraction of a millisecond is dropped. A negative, non-finite or out-of-range value is
/// refused with an error.
// cast_sign_loss: guard below ensures epoch_ms >= 0.0
// cast_possible_truncation: f64 as u64 saturates per Rust 1.45+, and a saturated value is past the
// range of a Timestamp, so it is refused below; sub-ms precision discarded intentionally
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub fn de_str_f64_epoch_ms_as_timestamp<'de, D>(
    deserializer: D,
) -> Result<jiff::Timestamp, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str(deserializer).and_then(|epoch_ms: f64| {
        if !epoch_ms.is_finite() || epoch_ms < 0.0 {
            return Err(serde::de::Error::custom(format!(
                "invalid epoch_ms: {epoch_ms}"
            )));
        }
        epoch_ms_as_timestamp(epoch_ms as u64)
    })
}

/// Deserialise a string decimal seconds value, such as `"1661978265.280067"`, as a [`Timestamp`](jiff::Timestamp).
///
/// The string must be ASCII digits with an optional fractional part (`"1661978265"`,
/// `"1661978265.5"`); a sign, an exponent or surrounding whitespace is refused. The decimal is
/// read exactly, so every fractional digit down to the nanosecond is kept; digits past the ninth
/// are dropped. A value past the latest instant a `Timestamp` can hold is refused with an error.
pub fn de_str_decimal_epoch_s_as_timestamp<'de, D>(
    deserializer: D,
) -> Result<jiff::Timestamp, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str_with(deserializer, |epoch_s| {
        let (secs, nanos) = parse_decimal_epoch_s(epoch_s)
            .ok_or_else(|| format!("invalid epoch_s: {epoch_s:?}"))?;
        timestamp_from_epoch_duration(std::time::Duration::new(secs, nanos))
            .ok_or_else(|| format!("epoch_s out of range: {epoch_s}"))
    })
}

/// The instant `epoch_ms` milliseconds after the epoch, or an error past a `Timestamp`'s range.
fn epoch_ms_as_timestamp<E: serde::de::Error>(epoch_ms: u64) -> Result<jiff::Timestamp, E> {
    timestamp_from_epoch_duration(std::time::Duration::from_millis(epoch_ms))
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
    use jiff::Timestamp;

    // One wrapper per deserialiser, used through `deserialize_with` as the venue types do.
    #[derive(serde::Deserialize)]
    struct U64Ms(#[serde(deserialize_with = "de_u64_epoch_ms_as_timestamp")] Timestamp);
    #[derive(serde::Deserialize)]
    struct StrU64Ms(#[serde(deserialize_with = "de_str_u64_epoch_ms_as_timestamp")] Timestamp);
    #[derive(serde::Deserialize)]
    struct StrF64Ms(#[serde(deserialize_with = "de_str_f64_epoch_ms_as_timestamp")] Timestamp);
    #[derive(serde::Deserialize)]
    struct StrDecimalS(
        #[serde(deserialize_with = "de_str_decimal_epoch_s_as_timestamp")] Timestamp,
    );

    macro_rules! read {
        ($name:ident, $json:expr) => {
            serde_json::from_str::<$name>($json).map(|wrapped| wrapped.0)
        };
    }

    fn at(rfc_3339: &str) -> Timestamp {
        rfc_3339.parse().unwrap()
    }

    #[test]
    fn a_duration_since_the_epoch_is_that_instant_in_utc() {
        assert_eq!(
            timestamp_from_epoch_duration(std::time::Duration::new(1_661_978_265, 280_067_001))
                .unwrap(),
            at("2022-08-31T20:37:45.280067001Z")
        );
        assert_eq!(
            timestamp_from_epoch_duration(std::time::Duration::ZERO).unwrap(),
            Timestamp::UNIX_EPOCH
        );
        // Past the latest instant a `Timestamp` can hold: `None`, not a panic.
        let last = Timestamp::MAX;
        let last_s = u64::try_from(last.as_second()).unwrap();
        assert_eq!(
            timestamp_from_epoch_duration(std::time::Duration::new(last_s, 999_999_999)),
            Some(last)
        );
        assert_eq!(
            timestamp_from_epoch_duration(std::time::Duration::new(last_s + 1, 0)),
            None
        );
        assert_eq!(
            timestamp_from_epoch_duration(std::time::Duration::MAX),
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
    fn an_instant_past_the_latest_timestamp_is_refused_rather_than_a_panic() {
        let last = Timestamp::MAX;
        let last_ms = last.as_millisecond();
        // `Timestamp::MAX` ends in .999999999, so its millisecond starts at .999.
        let last_ms_time = Timestamp::new(last.as_second(), 999_000_000).unwrap();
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

        let last_s = last.as_second();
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

    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct StrU64(#[serde(deserialize_with = "de_str")] u64);

    #[test]
    fn a_string_reads_whether_borrowed_escaped_or_owned() {
        let want = StrU64(1_234);
        // Borrowed from the input.
        assert_eq!(serde_json::from_str::<StrU64>(r#""1234""#).unwrap(), want);
        // Unescaped into a scratch buffer: `\u0033` is `3`.
        assert_eq!(
            serde_json::from_str::<StrU64>(r#""12\u00334""#).unwrap(),
            want
        );
        // Borrowed from a `&Value`.
        assert_eq!(
            <StrU64 as serde::Deserialize>::deserialize(&serde_json::json!("1234")).unwrap(),
            want
        );
        // Owned: from a `Value`, and from a reader, which can lend no string.
        assert_eq!(
            serde_json::from_value::<StrU64>(serde_json::json!("1234")).unwrap(),
            want
        );
        assert_eq!(
            serde_json::from_reader::<_, StrU64>(&br#""1234""#[..]).unwrap(),
            want
        );

        let at_s = at("2022-08-31T20:37:45.280067Z");
        assert_eq!(
            read!(StrDecimalS, r#""166197826\u0035.280067""#).unwrap(),
            at_s
        );
        assert_eq!(
            serde_json::from_value::<StrDecimalS>(serde_json::json!("1661978265.280067"))
                .unwrap()
                .0,
            at_s
        );
        assert_eq!(
            serde_json::from_reader::<_, StrDecimalS>(&br#""1661978265.280067""#[..])
                .unwrap()
                .0,
            at_s
        );
    }

    /// Refuses every string, so each way of holding one shows the refusal reaches the caller.
    fn de_refused<'de, D>(deserializer: D) -> Result<(), D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        de_str_with(deserializer, |_: &str| Err::<(), _>("nope"))
    }

    #[derive(Debug, serde::Deserialize)]
    struct Refused(#[serde(deserialize_with = "de_refused")] ());

    #[test]
    fn a_mapping_refusal_is_an_error_carrying_its_message_however_the_string_is_held() {
        let errors = [
            serde_json::from_str::<Refused>(r#""1234""#).unwrap_err(),
            serde_json::from_str::<Refused>(r#""12\u00334""#).unwrap_err(),
            serde_json::from_value::<Refused>(serde_json::json!("1234")).unwrap_err(),
        ];
        for error in errors {
            assert!(error.to_string().contains("nope"), "{error}");
        }
        let error = serde_json::from_str::<Refused>("1234").unwrap_err();
        assert!(error.to_string().contains("expected a string"), "{error}");
    }

    #[test]
    fn a_string_that_does_not_parse_or_is_not_a_string_is_refused() {
        let error = serde_json::from_str::<StrU64>(r#""12x4""#).unwrap_err();
        assert!(error.to_string().contains("invalid digit"), "{error}");
        // Unescaped, so parsed inside the visitor: `\u0078` is `x`.
        let error = serde_json::from_str::<StrU64>(r#""12\u00784""#).unwrap_err();
        assert!(error.to_string().contains("invalid digit"), "{error}");
        let error = serde_json::from_str::<StrU64>("1234").unwrap_err();
        assert!(error.to_string().contains("expected a string"), "{error}");
        let error = read!(StrDecimalS, r#""1.-2""#).unwrap_err();
        assert!(error.to_string().contains("invalid epoch_s"), "{error}");
    }
}
