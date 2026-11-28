//! The London Strategic Edge WebSocket tick frame, and the timestamp spellings it arrives in.

use super::mapper::subscription_id;
use crate::Identifier;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rustrade_integration::subscription::SubscriptionId;
use serde::{
    Deserialize, Deserializer,
    de::{self, Unexpected, Visitor},
};
use smol_str::SmolStr;
use std::fmt;

/// A tick published on the London Strategic Edge WebSocket.
///
/// One frame shape serves every market: every tick carries `symbol`, `ts`, `price`, `bid`, `ask`
/// and `volume`. Some markets add keys this type does not decode — the major forex pairs a
/// sequence number and a nanosecond `ts_ns`, European equities the `derived` and `spread_basis`
/// marks of a modelled quote, option contracts a `name` label.
///
/// ```json
/// {"type":"tick","symbol":"BTC/USD","ts":"2026-01-02T09:37:24.760146+00:00",
///  "price":42000.5,"bid":42000.5,"ask":42001.0,"volume":0.00155}
/// ```
///
/// # ⚠️ The tick is a QUOTE, not a print — except on the options channel
/// `price` equals `bid` exactly, on every tick sampled across every market family, before and
/// after the provider's move to its current API. Anything decoded from this frame as a trade is
/// therefore a bid-side quote wearing a trade's shape, and is not evidence that a transaction
/// occurred at that price or at all. See the trade transformer for what ships anyway and why.
///
/// # Option contract ticks differ in four ways
/// Option contracts tick on this same frame, under their OSI symbol (`SPY260930C00700000`):
///
/// - **`bid` and `ask` are `null` on every one**, while an equity tick on the same connection in
///   the same second carries both. It is a property of the channel, not of market hours, so an
///   option contract has no quote here at all — [`bid`](Self::bid) and [`ask`](Self::ask) are
///   optional for this reason alone.
/// - **The tick is a real print.** Over one identical window every option tick matched a row of the
///   provider's REST option-print tape exactly on `(price, volume)`, and vice versa. The quote
///   caveat above does not apply to it.
/// - **`ts` is whole-second.** Dozens of prints share one value, so an option tick's instant is
///   neither a unique key nor an ordering: arrival order is the only sequencing, and it was never
///   observed out of order.
/// - **An extra `name` key** carries a human-readable contract label. It is not decoded.
///
/// # ⚠️ `volume` is not a traded size on every market
/// Crypto and equity ticks carry a genuine per-tick size: summing it over three whole minutes of
/// one crypto symbol reproduced the provider's own one-minute candle volume to the last decimal.
/// FX and commodity ticks carried a **hard-coded `1.0`** on every tick sampled on the provider's
/// previous API, and on the current one a major forex pair's tick has carried `0` and gold's `1`.
/// Neither is a measured size, and either aggregates into a legitimate-looking total at any
/// resolution. European equity ticks carry `null`: no size at all, which decodes to `None`.
///
/// # ⚠️ Identical consecutive ticks are REAL and must not be filtered
/// Ticks routinely repeat a prior `(ts, price, bid, ask, volume)` signature — barely a third of a
/// sampled run was unique, and one signature recurred 49 times. They are nonetheless distinct
/// prints: de-duplicating them destroyed 3–10% of the volume that reconciles exactly against the
/// provider's candles. This is an aggregated cross-venue tape on which identical-size fills at the
/// same millisecond are ordinary. Do not add a de-duplication filter.
///
/// # The four [`Decimal`] fields carry ~15 significant digits, not arbitrary precision
/// This feed sends prices as JSON **numbers** rather than as strings, so they are parsed as `f64`
/// before reaching [`Decimal`]. The ceiling is therefore the `f64`'s: 15 significant digits survive
/// exactly, and a 17-digit literal like `10.123456789012345` lands as `10.123456789012344`. The
/// provider's own tick shapes (`42000.5`, `0.00155`, `16.9`) are nowhere near that, so no observed
/// value loses a digit.
///
/// Reading the provider's digits instead of the `f64` is **not available here**, and that is
/// structural rather than an omission: [`LseMessage`] is internally tagged, so serde buffers the
/// frame body into its `Content` type before this struct is deserialised, and `Content` stores a
/// JSON number as an already-parsed `f64`. A raw-text deserialiser — `serde_json::value::RawValue`
/// — cannot be driven from that buffer at all, for the same reason a borrowed `&str` symbol cannot
/// (see `de_tick_subscription_id`). Recovering the digits would mean giving up the derived
/// tagging for a hand-written dispatch on the crate's central wire enum.
#[derive(Clone, PartialEq, Eq, Debug, Deserialize)]
pub struct LseTick {
    /// Subscription identifier built from `symbol` during deserialisation.
    ///
    /// Constructing it here keeps the per-tick `format!` out of the transformer's hot path, and
    /// mirrors how every other WebSocket integration in this crate resolves a frame to its
    /// instrument.
    #[serde(rename = "symbol", deserialize_with = "de_tick_subscription_id")]
    pub subscription_id: SubscriptionId,

    /// The instant the provider stamped the tick with, to the precision it sent.
    ///
    /// # The spelling varies by market, on one connection
    /// Every `ts` is an RFC 3339 string, but the markets disagree on the details:
    /// - **Separator:** `T`, or a space (`2026-01-02 09:37:21.690159+00:00`, gold among others).
    ///   [`DateTime::parse_from_rfc3339`] **accepts** the space: RFC 3339 §5.6 permits it by
    ///   prior agreement, and `chrono` implements that lenience. It is a lenience rather than a
    ///   guarantee, so `a_space_separated_timestamp_decodes_to_the_same_instant_as_the_t_form`
    ///   pins it: a future `chrono` that tightened the grammar would fail the build rather than
    ///   silently drop those markets.
    /// - **Fraction:** none (UK and Canadian equities, option contracts), six digits (US equities,
    ///   crypto, futures, commodities) or nine (the major forex pairs and European equities).
    ///   All of it is kept, nanoseconds included.
    /// - **Offset:** `+00:00`, or `Z`.
    ///
    /// A string carrying no UTC offset is rejected rather than guessed at, as is a number: a
    /// mis-parsed timestamp is a silently misdated market event.
    #[serde(rename = "ts", deserialize_with = "de_timestamp")]
    pub time_exchange: DateTime<Utc>,

    /// The tick price. Equal to [`bid`](Self::bid) on every non-option sample taken, and the traded
    /// premium on an option contract; see the type-level note,
    /// which also covers the ~15-significant-digit ceiling this and the three fields below decode
    /// under.
    pub price: Decimal,

    /// The bid. `None` on every option contract tick, which the provider publishes as `null`;
    /// present on every other market sampled, and modelled rather than quoted on European equities.
    #[serde(default)]
    pub bid: Option<Decimal>,

    /// The ask. `None` on every option contract tick, which the provider publishes as `null`;
    /// present on every other market sampled, and modelled rather than quoted on European equities.
    #[serde(default)]
    pub ask: Option<Decimal>,

    /// The size traded at this tick — genuine on crypto and US equities, not a traded size on FX
    /// and commodities. `None` when the provider sends `null`, as it does on every European equity
    /// tick sampled. See the type-level note.
    #[serde(default)]
    pub volume: Option<Decimal>,
}

/// A frame received on the London Strategic Edge WebSocket data stream.
///
/// The stream carries control frames (subscription confirmations, pongs, errors) interleaved with
/// ticks, on the same connection and after the handshake has completed. Anything this integration
/// does not act on decodes to [`Other`](Self::Other) so a control frame cannot fail the parse and
/// take the stream down with it; the confirmations that carry meaning to the *handshake* are
/// decoded by the subscription types instead, where they can be acted on.
///
/// [`Error`](Self::Error) is modelled rather than collapsed into [`Other`](Self::Other), because it
/// is the only evidence the provider rejected something after the handshake stopped reading.
#[derive(Clone, PartialEq, Eq, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LseMessage {
    /// A tick.
    Tick(LseTick),

    /// A rejection raised outside a subscribe handshake.
    ///
    /// # Why no stream normally sees one
    /// The provider does **not** name the symbol it rejected, so a rejection arriving outside a
    /// handshake — a later `LIMIT_REACHED`, a `RATE_LIMITED` — cannot be routed to the stream it
    /// concerns. The shared [`connection`](super::connection) logs it once instead, and one
    /// arriving *during* a handshake fails that handshake.
    ///
    /// It is still decoded rather than collapsed into [`Other`](Self::Other), so a rejection that
    /// reaches a stream by any other route is reported rather than discarded in silence — the one
    /// thing a rejection must never be, since the only outward sign of one is a subscription that
    /// stops ticking.
    ///
    /// Both fields are optional for the same reason they are on the handshake's own rejection: a
    /// frame missing one must still decode, because failing the parse on an error frame would take
    /// the whole stream down over the message that was trying to report a problem.
    Error {
        /// The provider's error code, such as `LIMIT_REACHED` or `RATE_LIMITED`.
        #[serde(default)]
        code: Option<SmolStr>,

        /// The provider's own diagnostic.
        #[serde(default)]
        message: Option<SmolStr>,
    },

    /// Any other frame — a control frame, or one this integration does not model.
    #[serde(other)]
    Other,
}

impl Identifier<Option<SubscriptionId>> for LseMessage {
    /// A tick resolves to the subscription its symbol was registered under; anything else resolves
    /// to nothing.
    ///
    /// The `None` is what keeps control frames out of the market stream: the transformer drops an
    /// unidentifiable frame rather than attempting to convert it, so the two decoders never have to
    /// invent an event for a frame that describes none.
    fn id(&self) -> Option<SubscriptionId> {
        match self {
            Self::Tick(tick) => Some(tick.subscription_id.clone()),
            // A rejection names no subscription at all. The transformer consumes it before this
            // point; resolving it to an instrument would only offer it to a decoder that has
            // nothing to build from it.
            Self::Error { .. } | Self::Other => None,
        }
    }
}

/// Deserialise the tick's `symbol` into the [`SubscriptionId`] it was registered under.
///
/// # Why this is not typed as `&str`
/// Many symbols this feed publishes contain a `/`, and a JSON producer is free to spell that as
/// the escape `\/` — RFC 8259 lists it among the permitted escapes, and escaping it is common
/// enough that several encoders do it by default. A borrowed `&str` cannot be produced from an
/// escaped string, because unescaping needs somewhere to write the result, so a decoder typed that
/// way fails at runtime on a frame that is entirely legal. `SmolStr` accepts either spelling and
/// holds up to 23 bytes inline, so the symbol itself is not allocated.
///
/// The identifier is the symbol, so it is not allocated either — every symbol this feed publishes
/// fits inline. See [`subscription_id`].
fn de_tick_subscription_id<'de, D>(deserializer: D) -> Result<SubscriptionId, D::Error>
where
    D: Deserializer<'de>,
{
    SmolStr::deserialize(deserializer).map(|symbol| subscription_id(&symbol))
}

/// Deserialise a WebSocket timestamp in any of the spellings documented on
/// [`LseTick::time_exchange`].
///
/// A visitor rather than an owned string, so the per-tick path allocates nothing: a `ts` is longer
/// than a `SmolStr` holds inline.
fn de_timestamp<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
where
    D: Deserializer<'de>,
{
    deserializer.deserialize_str(TimestampVisitor)
}

struct TimestampVisitor;

impl Visitor<'_> for TimestampVisitor {
    type Value = DateTime<Utc>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .write_str("an RFC 3339 timestamp, or the same with a space separating date and time")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        DateTime::parse_from_rfc3339(value)
            .map(|parsed| parsed.with_timezone(&Utc))
            .map_err(|_| E::invalid_value(Unexpected::Str(value), &self))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// A tick in the RFC 3339 spelling with a `T` separator.
    const LIVE_T_SEPARATED: &str = r#"{"type":"tick","symbol":"BTC/USD",
        "ts":"2026-01-02T09:37:24.760146+00:00","price":42000.5,"bid":42000.5,
        "ask":42001.0,"volume":0.00155}"#;

    /// A tick from one of the markets that separates date and time with a space.
    const LIVE_SPACE_SEPARATED: &str = r#"{"type":"tick","symbol":"XAU/USD",
        "ts":"2026-01-02 09:37:21.690159+00:00","price":4000.1,"bid":4000.1,"ask":4000.4,
        "volume":1.0}"#;

    fn at(spelling: &str) -> DateTime<Utc> {
        spelling.parse::<DateTime<Utc>>().unwrap()
    }

    fn ts_of(frame: &str) -> DateTime<Utc> {
        serde_json::from_str::<LseTick>(frame)
            .unwrap()
            .time_exchange
    }

    #[test]
    fn a_t_separated_timestamp_decodes() {
        assert_eq!(ts_of(LIVE_T_SEPARATED), at("2026-01-02T09:37:24.760146Z"));
    }

    #[test]
    fn a_space_separated_timestamp_decodes_to_the_same_instant_as_the_t_form() {
        let spaced = ts_of(LIVE_SPACE_SEPARATED);
        let t_form = ts_of(&LIVE_SPACE_SEPARATED.replace("2026-01-02 09", "2026-01-02T09"));

        assert_eq!(spaced, t_form);
        assert_eq!(spaced, at("2026-01-02T09:37:21.690159Z"));
    }

    /// UK and Canadian equities and option contracts send whole seconds.
    #[test]
    fn a_timestamp_without_a_subsecond_component_decodes() {
        let frame = LIVE_T_SEPARATED.replace(".760146+00:00", "+00:00");
        assert_eq!(ts_of(&frame), at("2026-01-02T09:37:24Z"));
    }

    /// The major forex pairs and European equities send nine digits and `Z`. Every digit is kept:
    /// two ticks a few hundred nanoseconds apart stay apart.
    #[test]
    fn a_nanosecond_timestamp_keeps_its_nanoseconds() {
        let frame = LIVE_T_SEPARATED.replace(".760146+00:00", ".760146123Z");
        let decoded = ts_of(&frame);

        assert_eq!(decoded, at("2026-01-02T09:37:24.760146123Z"));
        assert_eq!(decoded.timestamp_subsec_nanos(), 760_146_123);
    }

    #[test]
    fn a_timestamp_without_an_offset_is_rejected() {
        let frame = LIVE_T_SEPARATED.replace("+00:00", "");
        assert!(serde_json::from_str::<LseTick>(&frame).is_err());
    }

    #[test]
    fn a_non_timestamp_string_is_rejected() {
        let frame = LIVE_T_SEPARATED.replace("2026-01-02T09:37:24.760146+00:00", "yesterday");
        assert!(serde_json::from_str::<LseTick>(&frame).is_err());
    }

    /// A numeric `ts` has not been seen live, and is not guessed at: seconds, milliseconds and
    /// microseconds are all plausible readings of one number.
    #[test]
    fn a_numeric_timestamp_is_rejected() {
        let frame =
            LIVE_T_SEPARATED.replace(r#""2026-01-02T09:37:24.760146+00:00""#, "1786091921.387");
        let error = serde_json::from_str::<LseTick>(&frame).unwrap_err();

        // The refusal names the spelling it wanted, which is what a reader of the stream's error
        // has to go on.
        assert!(
            error.to_string().contains("expected an RFC 3339 timestamp"),
            "{error}"
        );
    }

    /// The keys some markets add — a forex major's sequence, a European equity's modelled-quote
    /// marks — are not decoded and must not fail the frame.
    #[test]
    fn the_keys_a_market_adds_do_not_fail_the_frame() {
        for frame in [
            r#"{"type":"tick","symbol":"EUR/USD","ts":"2026-11-27T21:59:59.123456789Z",
                "price":1.1,"bid":1.1,"ask":1.10002,"volume":0,"event_id":"e1","pair_id":7,
                "seq":42,"ts_ns":1795831199123456789}"#,
            r#"{"type":"tick","symbol":"ASML.EU","ts":"2026-11-27T16:29:59.000000001Z",
                "price":700.1,"bid":700.1,"ask":700.3,"volume":null,"derived":true,
                "event_kind":"price_update","market":"eu_stocks","spread_basis":"modeled"}"#,
        ] {
            assert!(
                serde_json::from_str::<LseMessage>(frame)
                    .is_ok_and(|message| matches!(message, LseMessage::Tick(_))),
                "{frame}"
            );
        }
    }

    /// An option contract tick, synthetic but in the shape the options channel publishes: `bid`
    /// and `ask` present as `null`, a whole-second `ts`, an integer `volume` and a `name` label.
    const OPTION_TICK: &str = r#"{"type":"tick","symbol":"TEST261231C00010500",
        "ts":"2026-01-02T15:00:00+00:00","price":1.25,"bid":null,"ask":null,"volume":3,
        "name":"TEST $10.50 Call Dec 31"}"#;

    /// Both sides are null on every option tick. Required fields would fail the whole frame, and
    /// every print on the channel with it.
    #[test]
    fn an_option_tick_decodes_with_no_quote() {
        let tick: LseTick = serde_json::from_str(OPTION_TICK).unwrap();

        assert_eq!(tick.subscription_id.as_ref(), "TEST261231C00010500");
        assert_eq!(tick.price, dec!(1.25));
        assert_eq!(tick.volume, Some(dec!(3)));
        assert_eq!(tick.bid, None);
        assert_eq!(tick.ask, None);
        assert_eq!(tick.time_exchange, at("2026-01-02T15:00:00Z"));
    }

    /// The decoder builds the identifier on every tick, so it must fit inline for the longest
    /// symbol the feed publishes: an OSI contract on a six-character root.
    #[test]
    fn a_long_root_option_ticks_identifier_is_not_allocated() {
        let frame = OPTION_TICK.replace("TEST261231C00010500", "GOOGLX261231C00010500");
        let tick: LseTick = serde_json::from_str(&frame).unwrap();

        assert_eq!(tick.subscription_id.as_ref(), "GOOGLX261231C00010500");
        assert!(!tick.subscription_id.0.is_heap_allocated());
    }

    #[test]
    fn the_subscription_id_is_built_from_the_symbol() {
        let tick: LseTick = serde_json::from_str(LIVE_T_SEPARATED).unwrap();
        assert_eq!(tick.subscription_id, SubscriptionId::from("BTC/USD"));
    }

    #[test]
    fn a_tick_frame_decodes_as_a_tick() {
        let message: LseMessage = serde_json::from_str(LIVE_T_SEPARATED).unwrap();
        assert!(matches!(message, LseMessage::Tick(_)));
    }

    #[test]
    fn a_tick_identifies_itself_by_its_subscription() {
        let message: LseMessage = serde_json::from_str(LIVE_T_SEPARATED).unwrap();
        assert_eq!(
            message.id(),
            Some(SubscriptionId::from("BTC/USD")),
            "a tick must resolve to the subscription it was registered under"
        );
    }

    /// Control frames share the data stream with ticks. Failing the parse on one would take the
    /// stream down over a message the transformer has no interest in; resolving one to a
    /// subscription would offer it to a decoder.
    #[test]
    fn control_frames_decode_as_other_and_identify_no_subscription() {
        for input in [
            r#"{"type":"subscribed","symbol":"BTC/USD","count":1,"max":16}"#,
            r#"{"type":"pong","ts":1795869350}"#,
            r#"{"type":"welcome","message":"hello","symbols_available":1}"#,
        ] {
            let message: LseMessage = serde_json::from_str(input).unwrap();
            assert_eq!(message, LseMessage::Other, "failed on {input}");
            assert_eq!(message.id(), None, "{input}");
        }
    }

    /// A rejection raised after the handshake stopped reading is the one control frame that must
    /// not be discarded in silence — the provider names no symbol, so a swallowed rejection leaves
    /// a subscription that simply stops ticking as the only sign anything went wrong.
    #[test]
    fn a_rejection_decodes_as_an_error_rather_than_being_collapsed_into_other() {
        let message: LseMessage = serde_json::from_str(
            r#"{"type":"error","code":"LIMIT_REACHED","message":"Max 16 symbols"}"#,
        )
        .unwrap();

        assert_eq!(
            message,
            LseMessage::Error {
                code: Some("LIMIT_REACHED".into()),
                message: Some("Max 16 symbols".into()),
            }
        );
        assert_eq!(message.id(), None);
    }

    /// Failing the parse on an error frame would take the stream down over the message that was
    /// trying to report a problem, so a rejection missing either field must still decode.
    #[test]
    fn a_rejection_missing_its_fields_still_decodes_as_an_error() {
        let message: LseMessage = serde_json::from_str(r#"{"type":"error"}"#).unwrap();

        assert_eq!(
            message,
            LseMessage::Error {
                code: None,
                message: None,
            }
        );
    }

    /// `/` is in many symbols this feed publishes and RFC 8259 permits spelling it `\/`, which
    /// several JSON encoders do by default. A symbol decoded as a borrowed `&str` cannot survive
    /// that — unescaping needs somewhere to write — so this pins the owned decode.
    #[test]
    fn a_symbol_carrying_an_escaped_solidus_decodes_to_the_same_subscription() {
        let escaped: LseMessage = serde_json::from_str(
            r#"{"type":"tick","symbol":"BTC\/USD","ts":"2026-01-02T09:37:24.760146+00:00",
                "price":42000.5,"bid":42000.5,"ask":42001.0,"volume":0.00155}"#,
        )
        .unwrap();

        assert_eq!(escaped.id(), Some(SubscriptionId::from("BTC/USD")));
    }
}
