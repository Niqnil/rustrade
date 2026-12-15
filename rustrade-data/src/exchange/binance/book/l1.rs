use crate::{
    Identifier,
    books::Level,
    event::{MarketEvent, MarketIter},
    exchange::{binance::channel::BinanceChannel, subscription::ExchangeSub},
    subscription::book::OrderBookL1,
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{serde::de::de_str_with, subscription::SubscriptionId};
use serde::Deserialize;
use std::convert::Infallible;

/// [`Binance`](super::super::Binance) real-time OrderBook Level1 (top of books) message.
///
/// ### Raw Payload Examples
/// #### BinanceSpot OrderBookL1
/// See docs: <https://binance-docs.github.io/apidocs/spot/en/#individual-symbol-book-ticker-streams>
/// ```json
/// {
///     "u":22606535573,
///     "s":"ETHUSDT",
///     "b":"1215.27000000",
///     "B":"32.49110000",
///     "a":"1215.28000000",
///     "A":"13.93900000"
/// }
/// ```
///
/// #### BinanceFuturesUsd OrderBookL1
/// See docs: <https://binance-docs.github.io/apidocs/futures/en/#individual-symbol-book-ticker-streams>
/// ```json
/// {
///     "e":"bookTicker",
///     "u":22606535573,
///     "s":"ETHUSDT",
///     "b":"1215.27000000",
///     "B":"32.49110000",
///     "a":"1215.28000000",
///     "A":"13.93900000",
///     "T":1671621244670,
///     "E":1671621244673
/// }
/// ```
// `Serialize` is intentionally not derived: the `subscription_id` field is deserialized from the
// wire `s` symbol via `de_ob_l1_subscription_id`, so a derived `Serialize` would emit this struct's
// own field shape and not round-trip — and nothing serializes these wire types.
#[derive(Clone, PartialEq, PartialOrd, Debug, Deserialize)]
pub struct BinanceOrderBookL1 {
    #[serde(alias = "s", deserialize_with = "de_ob_l1_subscription_id")]
    pub subscription_id: SubscriptionId,
    /// The venue's transaction time (`T`) **where Binance sends one**, else the host clock at
    /// deserialisation.
    ///
    /// The two Binance surfaces this type serves differ, and the payload examples above show it:
    /// USD-M futures `bookTicker` carries `T`, Spot `bookTicker` carries only `{u, s, b, B, a, A}`.
    /// So on Spot the `default` fires on every message and this is a **local** instant, not a venue
    /// one. It is propagated to both `MarketEvent::time_exchange` and
    /// [`OrderBookL1::last_update_time`], which keeps those two consistent as that field's contract
    /// requires — but it means neither can be ranked against a Binance *trade*'s timestamp, which
    /// is the venue's. See `OrderBookL1::last_update_time` and, for the consumer side,
    /// `DefaultInstrumentMarketData::price` in the `rustrade` crate.
    ///
    /// `Timestamp::now` rather than an `Option`: `time_exchange` is not optional, so the receipt instant
    /// is the only available answer, and it is the correct ordering key for a live stream where
    /// receipt order *is* arrival order. Recording such a feed to a file bakes the recorder's clock
    /// in permanently, which is worth knowing before replaying one against venue-stamped data.
    #[serde(
        alias = "T",
        deserialize_with = "rustrade_integration::serde::de::de_u64_epoch_ms_as_timestamp",
        default = "Timestamp::now"
    )]
    pub time: Timestamp,
    #[serde(alias = "b", with = "rust_decimal::serde::str")]
    pub best_bid_price: Decimal,
    #[serde(alias = "B", with = "rust_decimal::serde::str")]
    pub best_bid_amount: Decimal,
    #[serde(alias = "a", with = "rust_decimal::serde::str")]
    pub best_ask_price: Decimal,
    #[serde(alias = "A", with = "rust_decimal::serde::str")]
    pub best_ask_amount: Decimal,
}

impl Identifier<Option<SubscriptionId>> for BinanceOrderBookL1 {
    fn id(&self) -> Option<SubscriptionId> {
        Some(self.subscription_id.clone())
    }
}

impl<InstrumentKey> From<(ExchangeId, InstrumentKey, BinanceOrderBookL1)>
    for MarketIter<InstrumentKey, OrderBookL1>
{
    fn from(
        (exchange_id, instrument, book): (ExchangeId, InstrumentKey, BinanceOrderBookL1),
    ) -> Self {
        let best_ask = if book.best_ask_price.is_zero() {
            None
        } else {
            Some(Level::new(book.best_ask_price, book.best_ask_amount))
        };

        let best_bid = if book.best_bid_price.is_zero() {
            None
        } else {
            Some(Level::new(book.best_bid_price, book.best_bid_amount))
        };

        Self(vec![Ok(MarketEvent {
            time_exchange: book.time,
            time_received: Timestamp::now(),
            exchange: exchange_id,
            instrument,
            kind: OrderBookL1 {
                last_update_time: book.time,
                best_bid,
                best_ask,
            },
        })])
    }
}

/// Deserialize a [`BinanceOrderBookL1`] "s" (eg/ "BTCUSDT") as the associated [`SubscriptionId`].
///
/// eg/ "@bookTicker|BTCUSDT"
pub fn de_ob_l1_subscription_id<'de, D>(deserializer: D) -> Result<SubscriptionId, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str_with(deserializer, |market| {
        Ok::<_, Infallible>(ExchangeSub::from((BinanceChannel::ORDER_BOOK_L1, market)).id())
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn the_subscription_id_reads_from_an_escaped_or_owned_string() {
        #[derive(Debug, Deserialize)]
        struct Id(#[serde(deserialize_with = "de_ob_l1_subscription_id")] SubscriptionId);

        let want = SubscriptionId::from("@bookTicker|BTCUSDT");
        // An escape is unescaped into a scratch buffer, so the string is not borrowed.
        let escaped = serde_json::from_str::<Id>(r#""BTCU\u0053DT""#).unwrap();
        assert_eq!(escaped.0, want);
        // A `Value` owns its strings.
        let owned = serde_json::from_value::<Id>(serde_json::json!("BTCUSDT")).unwrap();
        assert_eq!(owned.0, want);
    }

    mod de {
        use super::*;
        use rust_decimal_macros::dec;

        #[test]
        fn test_binance_order_book_l1() {
            struct TestCase {
                input: &'static str,
                expected: BinanceOrderBookL1,
            }

            let time = Timestamp::now();

            let tests = vec![
                TestCase {
                    // TC0: valid Spot BinanceOrderBookL1
                    input: r#"
                    {
                        "u":22606535573,
                        "s":"ETHUSDT",
                        "b":"1215.27000000",
                        "B":"32.49110000",
                        "a":"1215.28000000",
                        "A":"13.93900000"
                    }
                "#,
                    expected: BinanceOrderBookL1 {
                        subscription_id: SubscriptionId::from("@bookTicker|ETHUSDT"),
                        time,
                        best_bid_price: dec!(1215.27000000),
                        best_bid_amount: dec!(32.49110000),
                        best_ask_price: dec!(1215.28000000),
                        best_ask_amount: dec!(13.93900000),
                    },
                },
                TestCase {
                    // TC1: valid FuturePerpetual BinanceOrderBookL1
                    input: r#"
                    {
                        "e":"bookTicker",
                        "u":2286618712950,
                        "s":"BTCUSDT",
                        "b":"16858.90",
                        "B":"13.692",
                        "a":"16859.00",
                        "A":"30.219",
                        "T":1671621244670,
                        "E":1671621244673
                    }"#,
                    expected: BinanceOrderBookL1 {
                        subscription_id: SubscriptionId::from("@bookTicker|BTCUSDT"),
                        time,
                        best_bid_price: dec!(16858.90),
                        best_bid_amount: dec!(13.692),
                        best_ask_price: dec!(16859.00),
                        best_ask_amount: dec!(30.219),
                    },
                },
            ];

            for (index, test) in tests.into_iter().enumerate() {
                let actual = serde_json::from_str::<BinanceOrderBookL1>(test.input).unwrap();
                let actual = BinanceOrderBookL1 { time, ..actual };
                assert_eq!(actual, test.expected, "TC{} failed", index);
            }
        }
    }
}
