//! A transformer for Alpaca messages that may report nothing, or that need state kept across
//! messages to decode.
//!
//! The trade and quote transformers turn every message into an event. A status or band message may
//! report nothing a stream yields, and the status decoder remembers which undocumented codes it has
//! already logged. [`AlpacaDecoder`] states that decoding once per channel, and
//! [`AlpacaDecodeTransformer`] does the rest: it finds each message's instrument and stamps its
//! event.

use super::channel::AlpacaChannel;
use crate::{
    Identifier,
    error::DataError,
    event::MarketEvent,
    exchange::{Connector, ExchangeSub},
    subscription::{Map, SubscriptionKind},
    transformer::ExchangeTransformer,
};
use jiff::Timestamp;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    Transformer, protocol::websocket::WsMessage, subscription::SubscriptionId,
};
use serde::{
    Deserialize, Deserializer,
    de::{
        self, DeserializeOwned, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor,
        value::MapAccessDeserializer,
    },
};
use serde_json::Value;
use smol_str::SmolStr;
use std::{fmt, marker::PhantomData};
use tokio::sync::mpsc;

/// One Alpaca message, as the transformer routes it.
pub trait AlpacaMessage {
    /// The subscription the message belongs to: its channel and symbol.
    fn subscription_id(&self) -> &SubscriptionId;

    /// When the venue says the message's event happened.
    fn time_exchange(&self) -> Timestamp;
}

/// How one Alpaca channel's messages decode into events.
///
/// A decoder lives as long as its stream's connection: a reconnect starts a new one.
pub trait AlpacaDecoder: Default {
    /// A frame as Alpaca sends it: an array of messages.
    type Frame: for<'de> Deserialize<'de> + IntoIterator<Item = Self::Message>;
    /// One message in a frame.
    type Message: AlpacaMessage;
    /// What a message decodes into.
    type Event;

    /// The event `message` reports, or `None` if it reports nothing this stream yields.
    fn decode(&mut self, message: Self::Message) -> Option<Self::Event>;
}

/// Transformer for one Alpaca channel, producing each message's event with `Decoder`.
///
/// A message for a symbol the stream did not subscribe to is an error; one the decoder drops is
/// skipped without one.
#[derive(Debug)]
pub struct AlpacaDecodeTransformer<Exchange, InstrumentKey, Decoder> {
    instrument_map: Map<InstrumentKey>,
    exchange_id: ExchangeId,
    decoder: Decoder,
    phantom: PhantomData<Exchange>,
}

impl<Exchange, InstrumentKey, Decoder> AlpacaDecodeTransformer<Exchange, InstrumentKey, Decoder>
where
    Exchange: Connector,
    Decoder: AlpacaDecoder,
{
    fn new(instrument_map: Map<InstrumentKey>) -> Self {
        Self {
            instrument_map,
            exchange_id: Exchange::ID,
            decoder: Decoder::default(),
            phantom: PhantomData,
        }
    }
}

impl<Exchange, InstrumentKey, Kind, Decoder> ExchangeTransformer<Exchange, InstrumentKey, Kind>
    for AlpacaDecodeTransformer<Exchange, InstrumentKey, Decoder>
where
    Exchange: Connector + Send,
    InstrumentKey: Clone + Send + Sync,
    Kind: SubscriptionKind<Event = Decoder::Event> + Send,
    Decoder: AlpacaDecoder + Send,
{
    async fn init(
        instrument_map: Map<InstrumentKey>,
        _: &[MarketEvent<InstrumentKey, Kind::Event>],
        _: mpsc::UnboundedSender<WsMessage>,
    ) -> Result<Self, DataError> {
        Ok(Self::new(instrument_map))
    }
}

impl<Exchange, InstrumentKey, Decoder> Transformer
    for AlpacaDecodeTransformer<Exchange, InstrumentKey, Decoder>
where
    InstrumentKey: Clone,
    Decoder: AlpacaDecoder,
{
    type Error = DataError;
    type Input = Decoder::Frame;
    type Output = MarketEvent<InstrumentKey, Decoder::Event>;
    type OutputIter = Vec<Result<Self::Output, Self::Error>>;

    fn transform(&mut self, input: Self::Input) -> Self::OutputIter {
        let time_received = Timestamp::now();

        input
            .into_iter()
            .filter_map(|message| {
                // Found before decoding, so an unknown symbol is an error even when the decoder would
                // drop its message; cloned only for a message that becomes an event.
                let instrument = match self.instrument_map.find(message.subscription_id()) {
                    Ok(instrument) => instrument,
                    Err(unidentified) => {
                        return Some(Err(DataError::Socket(unidentified.to_string())));
                    }
                };
                let time_exchange = message.time_exchange();

                self.decoder.decode(message).map(|kind| {
                    Ok(MarketEvent {
                        time_exchange,
                        time_received,
                        exchange: self.exchange_id,
                        instrument: instrument.clone(),
                        kind,
                    })
                })
            })
            .collect()
    }
}

/// The messages of one `kind` in an Alpaca frame, in their order; a message of any other kind is
/// skipped.
///
/// A frame is an array of objects, each naming its kind in `T`. Alpaca writes `T` first, so a
/// message is read straight into `M`, with no copy of its fields; one of another kind is skipped
/// as it is read. A message whose `T` comes later is buffered first, so the order of its fields
/// never changes the result. A message with no `T`, or a `T` that is not a string, fails the frame.
///
/// A field repeated within a message is not refused in every case: a second `T` is ignored, and
/// when `T` comes later the last value of a repeated field is kept. Alpaca repeats none.
pub(crate) fn messages_of_kind<'de, D, M>(
    deserializer: D,
    kind: &'static str,
) -> Result<Vec<M>, D::Error>
where
    D: Deserializer<'de>,
    M: DeserializeOwned,
{
    deserializer.deserialize_seq(OfKind::<M>::new(kind))
}

/// Reads a frame, or one message of it, keeping only messages of `kind`.
struct OfKind<M> {
    kind: &'static str,
    message: PhantomData<fn() -> M>,
}

impl<M> OfKind<M> {
    fn new(kind: &'static str) -> Self {
        Self {
            kind,
            message: PhantomData,
        }
    }
}

impl<M> Clone for OfKind<M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<M> Copy for OfKind<M> {}

impl<'de, M: DeserializeOwned> Visitor<'de> for OfKind<M> {
    type Value = Vec<M>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an array of Alpaca messages")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut messages = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(message) = seq.next_element_seed(Message(self))? {
            messages.extend(message);
        }
        Ok(messages)
    }
}

/// One message of a frame: `Some` if it is of the kind wanted, `None` if not.
struct Message<M>(OfKind<M>);

impl<'de, M: DeserializeOwned> DeserializeSeed<'de> for Message<M> {
    type Value = Option<M>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de, M: DeserializeOwned> Visitor<'de> for Message<M> {
    type Value = Option<M>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an Alpaca message: an object with a `T` field")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let kind = self.0.kind;
        match map.next_key::<Key>()? {
            None => Err(de::Error::missing_field("T")),
            Some(Key::Tag) => {
                // A kind is a short string, held inline, so reading it allocates nothing.
                if map.next_value::<SmolStr>()? == kind {
                    M::deserialize(MapAccessDeserializer::new(map)).map(Some)
                } else {
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    Ok(None)
                }
            }
            Some(Key::Other(first)) => buffered(map, first, kind),
        }
    }
}

/// Reads a message whose first field is not `T`: every field is held until `T` is known.
fn buffered<'de, A, M>(mut map: A, first: String, kind: &str) -> Result<Option<M>, A::Error>
where
    A: MapAccess<'de>,
    M: DeserializeOwned,
{
    let mut fields = serde_json::Map::new();
    fields.insert(first, map.next_value()?);
    while let Some((key, value)) = map.next_entry::<String, Value>()? {
        fields.insert(key, value);
    }

    let tag = fields
        .get("T")
        .ok_or_else(|| de::Error::missing_field("T"))?;
    if SmolStr::deserialize(tag).map_err(de::Error::custom)? != kind {
        return Ok(None);
    }
    M::deserialize(&Value::Object(fields))
        .map(Some)
        .map_err(de::Error::custom)
}

/// Read a message's `S` (symbol) as the [`SubscriptionId`] of its symbol on `channel`.
///
/// The symbol is read as a [`SmolStr`], as the connection reads it to route the message, so a
/// symbol written with a JSON escape (`"BTC\/USD"`) decodes here as it routes there, wherever `T`
/// sits in the message. A symbol of up to 23 bytes is held inline, without allocating.
pub(super) fn symbol_subscription_id<'de, D: Deserializer<'de>>(
    deserializer: D,
    channel: AlpacaChannel,
) -> Result<SubscriptionId, D::Error> {
    SmolStr::deserialize(deserializer).map(|symbol| ExchangeSub::from((channel, symbol)).id())
}

/// A message's field name: `T`, or any other, kept to buffer its value.
enum Key {
    Tag,
    Other(String),
}

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_str(KeyVisitor)
    }
}

struct KeyVisitor;

impl Visitor<'_> for KeyVisitor {
    type Value = Key;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a field name")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<Self::Value, E> {
        Ok(if key == "T" {
            Key::Tag
        } else {
            Key::Other(key.to_owned())
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::exchange::alpaca::AlpacaIex;

    fn de_id<'de, D>(deserializer: D) -> Result<SubscriptionId, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        rustrade_integration::serde::de::de_str_with(deserializer, |symbol| {
            Ok::<_, std::convert::Infallible>(SubscriptionId::from(
                format!("test|{symbol}").as_str(),
            ))
        })
    }

    /// A message carrying a number, which decodes to itself when even and to nothing when odd.
    #[derive(Debug, Deserialize)]
    struct Numbered {
        #[serde(rename = "S", deserialize_with = "de_id")]
        id: SubscriptionId,
        n: u32,
    }

    impl AlpacaMessage for Numbered {
        fn subscription_id(&self) -> &SubscriptionId {
            &self.id
        }

        fn time_exchange(&self) -> Timestamp {
            Timestamp::new(i64::from(self.n), 0).unwrap()
        }
    }

    #[derive(Debug, Default)]
    struct EvenOnly {
        decoded: usize,
    }

    #[derive(Debug, Deserialize)]
    struct Frame(Vec<Numbered>);

    impl IntoIterator for Frame {
        type Item = Numbered;
        type IntoIter = std::vec::IntoIter<Numbered>;

        fn into_iter(self) -> Self::IntoIter {
            self.0.into_iter()
        }
    }

    impl AlpacaDecoder for EvenOnly {
        type Frame = Frame;
        type Message = Numbered;
        type Event = u32;

        fn decode(&mut self, message: Numbered) -> Option<u32> {
            self.decoded += 1;
            message.n.is_multiple_of(2).then_some(message.n)
        }
    }

    fn read_kind(text: &str, kind: &'static str) -> Result<Vec<Numbered>, serde_json::Error> {
        messages_of_kind(&mut serde_json::Deserializer::from_str(text), kind)
    }

    #[test]
    fn only_messages_of_the_kind_are_kept_in_order_whatever_their_field_order() {
        let text = r#"[
            {"T":"t","S":"AAPL","n":1},
            {"T":"q","S":"AAPL","c":[1,{"a":[2]}],"n":"not a number"},
            {"S":"MSFT","T":"t","n":2},
            {"n":3,"c":{"x":[]},"T":"t","S":"TSLA"},
            {"c":[{"T":"t"}],"T":"q"},
            {"T":"t","n":4,"S":"NVDA"}
        ]"#;

        let kept = read_kind(text, "t").unwrap();

        let read: Vec<_> = kept.iter().map(|m| (m.id.as_ref(), m.n)).collect();
        assert_eq!(
            read,
            vec![
                ("test|AAPL", 1),
                ("test|MSFT", 2),
                ("test|TSLA", 3),
                ("test|NVDA", 4)
            ]
        );
        assert!(read_kind(text, "b").unwrap().is_empty());
        assert!(read_kind("[]", "t").unwrap().is_empty());
    }

    /// Each Alpaca message reads the same whether `T` comes first, read straight from the frame,
    /// or later, read from the buffered fields.
    #[test]
    fn each_alpaca_message_reads_the_same_with_its_kind_first_or_later() {
        use crate::exchange::alpaca::{
            luld::AlpacaLuld, quote::AlpacaQuote, status::AlpacaStatus, trade::AlpacaTrade,
        };

        fn both<M: DeserializeOwned + fmt::Debug>(kind: &'static str, fields: &str) {
            let first = format!(r#"[{{"T":"{kind}",{fields}}}]"#);
            let later = format!(r#"[{{{fields},"T":"{kind}"}}]"#);
            let read = |text: &str| {
                let messages: Vec<M> =
                    messages_of_kind(&mut serde_json::Deserializer::from_str(text), kind)
                        .unwrap_or_else(|error| panic!("{text}: {error}"));
                assert_eq!(messages.len(), 1, "{text}");
                format!("{messages:?}")
            };
            assert_eq!(read(&first), read(&later), "{fields}");
        }

        both::<AlpacaTrade>(
            "t",
            r#""S":"AAPL","i":123,"x":"V","p":150.25,"s":100,"c":["@"],"z":"C","t":"2026-05-02T14:00:00.123456789Z""#,
        );
        both::<AlpacaTrade>(
            "t",
            r#""S":"BTC/USD","i":456,"p":60000.50,"s":0.0001,"tks":"B","t":"2026-05-02T14:00:00Z""#,
        );
        both::<AlpacaQuote>(
            "q",
            r#""S":"AAPL","ax":"V","ap":150.25,"as":100,"bx":"Q","bp":150.20,"bs":200,"c":["R"],"z":"C","t":"2026-05-02T14:00:00Z""#,
        );
        both::<AlpacaLuld>(
            "l",
            r#""S":"IONM","u":3.2451,"d":null,"i":"B","t":"2023-04-06T13:34:45.565004401Z","z":"C""#,
        );
        both::<AlpacaStatus>(
            "s",
            r#""S":"AAPL","sc":"H","sm":"Trading Halt","rc":"T12","rm":"Halted","t":"2021-02-22T19:15:00Z","z":"C""#,
        );
    }

    /// A symbol written with a JSON escape reads as the connection routes it, on every stream,
    /// with `T` first (read straight from the frame) and later (read from the buffered fields).
    #[test]
    fn an_escaped_symbol_reads_as_its_unescaped_subscription_id_on_every_stream() {
        use crate::exchange::alpaca::{
            luld::AlpacaLuld, quote::AlpacaQuote, status::AlpacaStatus, trade::AlpacaTrade,
        };

        fn ids<M: DeserializeOwned>(
            kind: &'static str,
            fields: &str,
            id: impl Fn(&M) -> &SubscriptionId,
        ) -> [SubscriptionId; 2] {
            [
                format!(r#"[{{"T":"{kind}",{fields}}}]"#),
                format!(r#"[{{{fields},"T":"{kind}"}}]"#),
            ]
            .map(|text| {
                let messages: Vec<M> =
                    messages_of_kind(&mut serde_json::Deserializer::from_str(&text), kind)
                        .unwrap_or_else(|error| panic!("{text}: {error}"));
                assert_eq!(messages.len(), 1, "{text}");
                id(&messages[0]).clone()
            })
        }
        let expected = |id: &str| [SubscriptionId::from(id), SubscriptionId::from(id)];

        assert_eq!(
            ids::<AlpacaTrade>(
                "t",
                r#""S":"BTC\/USD","i":456,"p":60000.5,"s":0.5,"tks":"B","t":"2026-05-02T14:00:00Z""#,
                |m| &m.subscription_id,
            ),
            expected("trades|BTC/USD"),
        );
        assert_eq!(
            ids::<AlpacaQuote>(
                "q",
                r#""S":"BTC\/USD","ap":60000.5,"as":1.0,"bp":60000.0,"bs":2.0,"t":"2026-05-02T14:00:00Z""#,
                |m| &m.subscription_id,
            ),
            expected("quotes|BTC/USD"),
        );
        assert_eq!(
            ids::<AlpacaLuld>(
                "l",
                r#""S":"BRK\u002EB","u":3.24,"d":2.65,"i":"B","t":"2023-04-06T13:34:45Z","z":"C""#,
                |m| &m.subscription_id,
            ),
            expected("lulds|BRK.B"),
        );
        assert_eq!(
            ids::<AlpacaStatus>(
                "s",
                r#""S":"BRK\u002EB","sc":"H","rc":"T12","t":"2021-02-22T19:15:00Z","z":"C""#,
                |m| &m.subscription_id,
            ),
            expected("statuses|BRK.B"),
        );
    }

    #[test]
    fn a_message_without_a_string_kind_or_a_kept_one_that_does_not_read_fails_the_frame() {
        for text in [
            // No `T`, read with `T` expected first and with another field first.
            r#"[{}]"#,
            r#"[{"S":"AAPL","n":1}]"#,
            // A `T` that is not a string, first and later.
            r#"[{"T":1,"S":"AAPL","n":1}]"#,
            r#"[{"S":"AAPL","T":null,"n":1}]"#,
            // A message of the kind kept that does not read as one, first and later.
            r#"[{"T":"t","S":"AAPL","n":"x"}]"#,
            r#"[{"S":"AAPL","T":"t"}]"#,
            // Not an array of objects.
            r#"{"T":"t"}"#,
            r#"["t"]"#,
        ] {
            assert!(read_kind(text, "t").is_err(), "{text}");
        }

        // The error says what was expected, as a log of the failed frame shows it.
        let error = read_kind(r#"{"T":"t"}"#, "t").unwrap_err().to_string();
        assert!(error.contains("an array of Alpaca messages"), "{error}");
        let error = read_kind(r#"["t"]"#, "t").unwrap_err().to_string();
        assert!(error.contains("an Alpaca message"), "{error}");
    }

    #[test]
    fn each_message_becomes_its_event_a_dropped_one_nothing_and_an_unknown_symbol_an_error() {
        let map = Map([(SubscriptionId::from("test|AAPL"), 1_u8)]
            .into_iter()
            .collect());
        let mut transformer = AlpacaDecodeTransformer::<AlpacaIex, u8, EvenOnly>::new(map);
        let frame: Frame = serde_json::from_str(
            r#"[{"S":"AAPL","n":2},{"S":"AAPL","n":3},{"S":"MSFT","n":4},{"S":"AAPL","n":6}]"#,
        )
        .unwrap();

        let results = transformer.transform(frame);

        assert_eq!(results.len(), 3, "{results:?}");
        let event = results[0].as_ref().unwrap();
        assert_eq!(
            (event.exchange, event.instrument, event.kind),
            (ExchangeId::AlpacaIex, 1, 2)
        );
        assert_eq!(event.time_exchange.as_second(), 2);
        assert!(matches!(results[1], Err(DataError::Socket(_))));
        assert_eq!(results[2].as_ref().unwrap().kind, 6);
        // The unidentified message never reached the decoder.
        assert_eq!(transformer.decoder.decoded, 3);
    }
}
