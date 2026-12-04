use super::BinanceChannel;
use crate::{
    Identifier,
    event::{MarketEvent, MarketIter},
    exchange::ExchangeSub,
    subscription::trade::PublicTrade,
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{Side, exchange::ExchangeId};
use rustrade_integration::{serde::de::de_str_with, subscription::SubscriptionId};
use serde::Deserialize;
use smol_str::format_smolstr;
use std::convert::Infallible;

/// Binance real-time trade message.
///
/// Note:
/// For [`BinanceFuturesUsd`](super::futures::BinanceFuturesUsd) this real-time stream is
/// undocumented.
///
/// See discord: <https://discord.com/channels/910237311332151317/923160222711812126/975712874582388757>
///
/// ### Raw Payload Examples
/// See docs: <https://binance-docs.github.io/apidocs/spot/en/#trade-streams>
/// #### Spot Side::Buy Trade
/// ```json
/// {
///     "e":"trade",
///     "E":1649324825173,
///     "s":"ETHUSDT",
///     "t":1000000000,
///     "p":"10000.19",
///     "q":"0.239000",
///     "b":10108767791,
///     "a":10108764858,
///     "T":1749354825200,
///     "m":false,
///     "M":true
/// }
/// ```
///
/// #### FuturePerpetual Side::Sell Trade
/// ```json
/// {
///     "e": "trade",
///     "E": 1649839266194,
///     "T": 1749354825200,
///     "s": "ETHUSDT",
///     "t": 1000000000,
///     "p":"10000.19",
///     "q":"0.239000",
///     "X": "MARKET",
///     "m": true
/// }
/// ```
// `Serialize` is intentionally not derived: the `subscription_id` field is deserialized from the
// wire `s` symbol via `de_trade_subscription_id`, so a derived `Serialize` would emit this struct's
// own field shape and not round-trip — and nothing serializes these wire types.
#[derive(Clone, PartialEq, PartialOrd, Debug, Deserialize)]
pub struct BinanceTrade {
    #[serde(alias = "s", deserialize_with = "de_trade_subscription_id")]
    pub subscription_id: SubscriptionId,
    #[serde(
        alias = "T",
        deserialize_with = "rustrade_integration::serde::de::de_u64_epoch_ms_as_timestamp"
    )]
    pub time: Timestamp,
    #[serde(alias = "t")]
    pub id: u64,
    #[serde(
        alias = "p",
        deserialize_with = "rustrade_integration::serde::de::de_str"
    )]
    pub price: Decimal,
    #[serde(
        alias = "q",
        deserialize_with = "rustrade_integration::serde::de::de_str"
    )]
    pub amount: Decimal,
    #[serde(alias = "m", deserialize_with = "de_side_from_buyer_is_maker")]
    pub side: Side,
}

impl Identifier<Option<SubscriptionId>> for BinanceTrade {
    fn id(&self) -> Option<SubscriptionId> {
        Some(self.subscription_id.clone())
    }
}

impl<InstrumentKey> From<(ExchangeId, InstrumentKey, BinanceTrade)>
    for MarketIter<InstrumentKey, PublicTrade>
{
    fn from((exchange_id, instrument, trade): (ExchangeId, InstrumentKey, BinanceTrade)) -> Self {
        Self(vec![Ok(MarketEvent {
            time_exchange: trade.time,
            time_received: Timestamp::now(),
            exchange: exchange_id,
            instrument,
            kind: PublicTrade {
                id: format_smolstr!("{}", trade.id),
                price: trade.price,
                amount: trade.amount,
                side: Some(trade.side),
            },
        })])
    }
}

/// Deserialize a [`BinanceTrade`] "s" (eg/ "BTCUSDT") as the associated [`SubscriptionId`]
/// (eg/ "@trade|BTCUSDT").
pub fn de_trade_subscription_id<'de, D>(deserializer: D) -> Result<SubscriptionId, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    de_str_with(deserializer, |market| {
        Ok::<_, Infallible>(ExchangeSub::from((BinanceChannel::TRADES, market)).id())
    })
}

/// Deserialize a [`BinanceTrade`] "buyer_is_maker" boolean field to a [`Side`].
///
/// Variants:
/// buyer_is_maker => Side::Sell
/// !buyer_is_maker => Side::Buy
pub fn de_side_from_buyer_is_maker<'de, D>(deserializer: D) -> Result<Side, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(|buyer_is_maker| {
        if buyer_is_maker {
            Side::Sell
        } else {
            Side::Buy
        }
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn the_subscription_id_reads_from_an_escaped_or_owned_string() {
        #[derive(Debug, Deserialize)]
        struct Id(#[serde(deserialize_with = "de_trade_subscription_id")] SubscriptionId);

        let want = SubscriptionId::from("@trade|BTCUSDT");
        // An escape is unescaped into a scratch buffer, so the string is not borrowed.
        let escaped = serde_json::from_str::<Id>(r#""BTCU\u0053DT""#).unwrap();
        assert_eq!(escaped.0, want);
        // A `Value` owns its strings.
        let owned = serde_json::from_value::<Id>(serde_json::json!("BTCUSDT")).unwrap();
        assert_eq!(owned.0, want);
    }

    mod de {
        use std::time::Duration;

        use super::*;
        use rust_decimal_macros::dec;
        use rustrade_integration::{error::SocketError, serde::de::timestamp_from_epoch_duration};
        use serde::de::Error;

        #[test]
        fn test_binance_trade() {
            struct TestCase {
                input: &'static str,
                expected: Result<BinanceTrade, SocketError>,
            }

            let tests = vec![
                TestCase {
                    // TC0: Spot trade valid
                    input: r#"
                    {
                        "e":"trade","E":1649324825173,"s":"ETHUSDT","t":1000000000,
                        "p":"10000.19","q":"0.239000","b":10108767791,"a":10108764858,
                        "T":1749354825200,"m":false,"M":true
                    }
                    "#,
                    expected: Ok(BinanceTrade {
                        subscription_id: SubscriptionId::from("@trade|ETHUSDT"),
                        time: timestamp_from_epoch_duration(Duration::from_millis(1749354825200))
                            .unwrap(),
                        id: 1000000000,
                        price: dec!(10000.19),
                        amount: dec!(0.239000),
                        side: Side::Buy,
                    }),
                },
                TestCase {
                    // TC1: Spot trade malformed w/ "yes" is_buyer_maker field
                    input: r#"{
                        "e":"trade","E":1649324825173,"s":"ETHUSDT","t":1000000000,
                        "p":"10000.19000000","q":"0.239000","b":10108767791,"a":10108764858,
                        "T":1649324825173,"m":"yes","M":true
                    }"#,
                    expected: Err(SocketError::Deserialise {
                        error: serde_json::Error::custom(""),
                        payload: "".to_owned(),
                    }),
                },
                TestCase {
                    // TC2: FuturePerpetual trade w/ type MARKET
                    input: r#"
                    {
                        "e": "trade","E": 1649839266194,"T": 1749354825200,"s": "ETHUSDT",
                        "t": 1000000000,"p":"10000.19","q":"0.239000","X": "MARKET","m": true
                    }
                    "#,
                    expected: Ok(BinanceTrade {
                        subscription_id: SubscriptionId::from("@trade|ETHUSDT"),
                        time: timestamp_from_epoch_duration(Duration::from_millis(1749354825200))
                            .unwrap(),
                        id: 1000000000,
                        price: dec!(10000.19),
                        amount: dec!(0.239000),
                        side: Side::Sell,
                    }),
                },
                TestCase {
                    // TC3: FuturePerpetual trade w/ type LIQUIDATION
                    input: r#"
                    {
                        "e": "trade","E": 1649839266194,"T": 1749354825200,"s": "ETHUSDT",
                        "t": 1000000000,"p":"10000.19","q":"0.239000","X": "LIQUIDATION","m": false
                    }
                    "#,
                    expected: Ok(BinanceTrade {
                        subscription_id: SubscriptionId::from("@trade|ETHUSDT"),
                        time: timestamp_from_epoch_duration(Duration::from_millis(1749354825200))
                            .unwrap(),
                        id: 1000000000,
                        price: dec!(10000.19),
                        amount: dec!(0.239000),
                        side: Side::Buy,
                    }),
                },
                TestCase {
                    // TC4: FuturePerpetual trade w/ type LIQUIDATION
                    input: r#"{
                        "e": "trade","E": 1649839266194,"T": 1749354825200,"s": "ETHUSDT",
                        "t": 1000000000,"p":"10000.19","q":"0.239000","X": "INSURANCE_FUND","m": false
                    }"#,
                    expected: Ok(BinanceTrade {
                        subscription_id: SubscriptionId::from("@trade|ETHUSDT"),
                        time: timestamp_from_epoch_duration(Duration::from_millis(1749354825200))
                            .unwrap(),
                        id: 1000000000,
                        price: dec!(10000.19),
                        amount: dec!(0.239000),
                        side: Side::Buy,
                    }),
                },
            ];

            for (index, test) in tests.into_iter().enumerate() {
                let actual = serde_json::from_str::<BinanceTrade>(test.input);
                match (actual, test.expected) {
                    (Ok(actual), Ok(expected)) => {
                        assert_eq!(actual, expected, "TC{} failed", index)
                    }
                    (Err(_), Err(_)) => {
                        // Test passed
                    }
                    (actual, expected) => {
                        // Test failed
                        panic!(
                            "TC{index} failed because actual != expected. \nActual: {actual:?}\nExpected: {expected:?}\n"
                        );
                    }
                }
            }
        }
    }
}
