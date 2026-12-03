//! Reading a Hyperliquid WebSocket frame's `data` by its `channel`, without buffering it.

use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeOwned, IgnoredAny, MapAccess, Visitor},
};
use serde_json::Value;
use smol_str::SmolStr;
use std::{fmt, marker::PhantomData};

/// The `data` of a Hyperliquid frame `{"channel": .., "data": ..}` if its channel is `channel`,
/// or `None` for a frame of any other channel.
///
/// Hyperliquid writes `channel` first, so `data` is read straight into `T`, with no copy of it;
/// the `data` of another channel is skipped as it is read. A `data` that comes before `channel`
/// is buffered first, so the order of the fields never changes the result. Other fields are
/// ignored.
///
/// The frame fails if it is not an object, if `channel` is missing or not a string, if `channel`
/// or `data` is repeated, or if `channel` is `channel` and `data` is missing or is not a `T`.
pub(super) fn channel_data<'de, D, T>(deserializer: D, channel: &str) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    deserializer.deserialize_map(ChannelData {
        channel,
        data: PhantomData,
    })
}

/// Reads a frame, keeping its `data` only if the frame is of `channel`.
struct ChannelData<'a, T> {
    channel: &'a str,
    data: PhantomData<fn() -> T>,
}

impl<'de, T: DeserializeOwned> Visitor<'de> for ChannelData<'_, T> {
    type Value = Option<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a Hyperliquid message: an object with a `channel` field")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        // Whether the frame is of `channel`, once `channel` has been read.
        let mut wanted = None;
        // `data`, once read, while `channel` is still unknown.
        let mut buffered = None;
        let mut data = None;
        let mut seen_data = false;

        while let Some(field) = map.next_key::<Field>()? {
            match field {
                Field::Channel => {
                    if wanted.is_some() {
                        return Err(de::Error::duplicate_field("channel"));
                    }
                    // A channel name is a short string, held inline, so reading it allocates
                    // nothing.
                    let is_wanted = map.next_value::<SmolStr>()? == self.channel;
                    wanted = Some(is_wanted);
                    if let Some(value) = buffered.take()
                        && is_wanted
                    {
                        data = Some(T::deserialize(value).map_err(de::Error::custom)?);
                    }
                }
                Field::Data => {
                    if seen_data {
                        return Err(de::Error::duplicate_field("data"));
                    }
                    seen_data = true;
                    match wanted {
                        Some(true) => data = Some(map.next_value::<T>()?),
                        Some(false) => {
                            map.next_value::<IgnoredAny>()?;
                        }
                        None => buffered = Some(map.next_value::<Value>()?),
                    }
                }
                Field::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }

        match wanted {
            None => Err(de::Error::missing_field("channel")),
            Some(false) => Ok(None),
            Some(true) => data
                .map(Some)
                .ok_or_else(|| de::Error::missing_field("data")),
        }
    }
}

/// A frame's field name: `channel`, `data`, or any other, which is skipped.
enum Field {
    Channel,
    Data,
    Other,
}

impl<'de> Deserialize<'de> for Field {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_identifier(FieldVisitor)
    }
}

struct FieldVisitor;

impl Visitor<'_> for FieldVisitor {
    type Value = Field;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a field name")
    }

    fn visit_str<E: de::Error>(self, field: &str) -> Result<Self::Value, E> {
        Ok(match field {
            "channel" => Field::Channel,
            "data" => Field::Data,
            _ => Field::Other,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    /// A frame's `data` decoded as `{"x": u64}` when its channel is `wanted`.
    #[derive(Debug, PartialEq, Deserialize)]
    struct Data {
        x: u64,
    }

    fn decode(frame: &str) -> Result<Option<Data>, String> {
        let mut deserializer = serde_json::Deserializer::from_str(frame);
        channel_data::<_, Data>(&mut deserializer, "wanted").map_err(|error| error.to_string())
    }

    fn error(frame: &str) -> String {
        decode(frame).unwrap_err()
    }

    #[test]
    fn test_wanted_channel_yields_its_data_in_either_field_order() {
        let want = Ok(Some(Data { x: 7 }));
        assert_eq!(decode(r#"{"channel":"wanted","data":{"x":7}}"#), want);
        assert_eq!(decode(r#"{"data":{"x":7},"channel":"wanted"}"#), want);
    }

    #[test]
    fn test_other_fields_are_ignored_wherever_they_are() {
        let want = Ok(Some(Data { x: 7 }));
        assert_eq!(
            decode(r#"{"a":[1,{"b":2}],"channel":"wanted","c":"d","data":{"x":7},"e":null}"#),
            want
        );
        assert_eq!(
            decode(r#"{"a":1,"data":{"x":7},"c":{},"channel":"wanted","e":2}"#),
            want
        );
    }

    #[test]
    fn test_a_channel_name_is_read_unescaped() {
        assert_eq!(
            decode(r#"{"channel":"wanted","data":{"x":7}}"#),
            Ok(Some(Data { x: 7 }))
        );
    }

    #[test]
    fn test_other_channel_yields_none_whatever_its_data() {
        for frame in [
            r#"{"channel":"pong"}"#,
            r#"{"channel":"subscriptionResponse","data":{"method":"subscribe"}}"#,
            r#"{"data":{"method":"subscribe"},"channel":"subscriptionResponse"}"#,
            r#"{"channel":"other","data":5}"#,
            r#"{"channel":"Wanted","data":{"x":7}}"#,
        ] {
            assert_eq!(decode(frame), Ok(None), "{frame}");
        }
    }

    #[test]
    fn test_missing_or_non_string_channel_fails() {
        assert!(error(r#"{"data":{"x":7}}"#).contains("missing field `channel`"));
        assert!(error(r#"{}"#).contains("missing field `channel`"));
        for frame in [
            r#"{"channel":0,"data":{"x":7}}"#,
            r#"{"channel":null,"data":{"x":7}}"#,
            r#"{"data":{"x":7},"channel":{"name":"wanted"}}"#,
        ] {
            assert!(error(frame).contains("invalid type"), "{frame}");
        }
    }

    #[test]
    fn test_wanted_channel_without_data_fails() {
        assert!(error(r#"{"channel":"wanted"}"#).contains("missing field `data`"));
        assert!(error(r#"{"channel":"wanted","other":{"x":7}}"#).contains("missing field `data`"));
    }

    #[test]
    fn test_wanted_channel_with_data_of_the_wrong_shape_fails_in_either_order() {
        for frame in [
            r#"{"channel":"wanted","data":5}"#,
            r#"{"channel":"wanted","data":null}"#,
            r#"{"channel":"wanted","data":{"y":7}}"#,
            r#"{"data":5,"channel":"wanted"}"#,
            r#"{"data":{"y":7},"channel":"wanted"}"#,
        ] {
            assert!(decode(frame).is_err(), "{frame}");
        }
    }

    #[test]
    fn test_a_repeated_channel_or_data_fails() {
        for frame in [
            r#"{"channel":"wanted","channel":"other","data":{"x":7}}"#,
            r#"{"channel":"other","channel":"wanted","data":{"x":7}}"#,
            r#"{"data":{"x":7},"channel":"wanted","channel":"wanted"}"#,
        ] {
            assert!(
                error(frame).contains("duplicate field `channel`"),
                "{frame}"
            );
        }
        for frame in [
            r#"{"channel":"wanted","data":{"x":7},"data":{"x":8}}"#,
            r#"{"data":{"x":7},"data":{"x":8},"channel":"wanted"}"#,
            r#"{"data":{"x":7},"channel":"wanted","data":{"x":8}}"#,
            r#"{"channel":"other","data":1,"data":2}"#,
        ] {
            assert!(error(frame).contains("duplicate field `data`"), "{frame}");
        }
    }

    #[test]
    fn test_a_frame_that_is_not_an_object_fails() {
        for frame in [r#"["wanted",{"x":7}]"#, r#""wanted""#, "null", "7"] {
            let error = error(frame);
            assert!(
                error.contains("expected a Hyperliquid message: an object with a `channel` field"),
                "{frame}: {error}"
            );
        }
    }
}
