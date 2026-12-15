use crate::{
    Identifier,
    event::{MarketEvent, MarketIter},
    exchange::ExchangeSub,
    subscription::trade::PublicTrade,
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{Side, exchange::ExchangeId};
use rustrade_integration::subscription::SubscriptionId;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Terse type alias for an [`Okx`](super::Okx) real-time trades WebSocket message.
pub type OkxTrades = OkxMessage<OkxTrade>;

/// [`Okx`](super::Okx) market data WebSocket message.
///
/// ### Raw Payload Examples
/// See docs: <https://www.okx.com/docs-v5/en/#websocket-api-public-channel>
/// #### Spot Buy Trade
/// ```json
/// {
///   "arg": {
///     "channel": "trades",
///     "instId": "BTC-USDT"
///   },
///   "data": [
///     {
///       "instId": "BTC-USDT",
///       "tradeId": "130639474",
///       "px": "42219.9",
///       "sz": "0.12060306",
///       "side": "buy",
///       "ts": "1630048897897"
///     }
///   ]
/// }
/// ```
///
/// #### Option Call Sell Trade
/// ```json
/// {
///   "arg": {
///     "channel": "trades",
///     "instId": "BTC-USD-231229-35000-C"
///   },
///   "data": [
///     {
///       "instId": "BTC-USD-231229-35000-C",
///       "tradeId": "4",
///       "px": "0.1525",
///       "sz": "21",
///       "side": "sell",
///       "ts": "1681473269025"
///     }
///   ]
/// }
/// ```
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Deserialize, Serialize)]
pub struct OkxMessage<T> {
    #[serde(
        rename = "arg",
        deserialize_with = "de_okx_message_arg_as_subscription_id"
    )]
    pub subscription_id: SubscriptionId,
    pub data: Vec<T>,
}

impl<T> Identifier<Option<SubscriptionId>> for OkxMessage<T> {
    fn id(&self) -> Option<SubscriptionId> {
        Some(self.subscription_id.clone())
    }
}

/// [`Okx`](super::Okx) real-time trade WebSocket message.
///
/// See [`OkxMessage`] for full raw payload examples.
///
/// See docs: <https://www.okx.com/docs-v5/en/#websocket-api-public-channel-trades-channel>
#[derive(Clone, PartialEq, PartialOrd, Debug, Deserialize, Serialize)]
pub struct OkxTrade {
    #[serde(rename = "tradeId")]
    pub id: String,
    #[serde(
        rename = "px",
        deserialize_with = "rustrade_integration::serde::de::de_str"
    )]
    pub price: Decimal,
    #[serde(
        rename = "sz",
        deserialize_with = "rustrade_integration::serde::de::de_str"
    )]
    pub amount: Decimal,
    pub side: Side,
    #[serde(
        rename = "ts",
        deserialize_with = "rustrade_integration::serde::de::de_str_u64_epoch_ms_as_timestamp"
    )]
    pub time: Timestamp,
}

impl<InstrumentKey: Clone> From<(ExchangeId, InstrumentKey, OkxTrades)>
    for MarketIter<InstrumentKey, PublicTrade>
{
    fn from((exchange, instrument, trades): (ExchangeId, InstrumentKey, OkxTrades)) -> Self {
        trades
            .data
            .into_iter()
            .map(|trade| {
                Ok(MarketEvent {
                    time_exchange: trade.time,
                    time_received: Timestamp::now(),
                    exchange,
                    instrument: instrument.clone(),
                    kind: PublicTrade {
                        id: trade.id.into(),
                        price: trade.price,
                        amount: trade.amount,
                        side: Some(trade.side),
                    },
                })
            })
            .collect()
    }
}

/// Deserialize an [`OkxMessage`] "arg" field as a [`SubscriptionId`].
fn de_okx_message_arg_as_subscription_id<'de, D>(
    deserializer: D,
) -> Result<SubscriptionId, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Arg<'a> {
        // Borrowed from the frame where it can be; owned when it holds an escape or is read from
        // a `Value` or a reader, which a `&str` field would refuse.
        #[serde(borrow)]
        channel: Cow<'a, str>,
        #[serde(borrow)]
        inst_id: Cow<'a, str>,
    }

    Deserialize::deserialize(deserializer)
        .map(|arg: Arg<'_>| ExchangeSub::from((arg.channel, arg.inst_id)).id())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    mod de {
        use super::*;
        use rust_decimal_macros::dec;
        use rustrade_integration::{error::SocketError, serde::de::timestamp_from_epoch_duration};
        use std::time::Duration;

        #[test]
        fn the_subscription_id_reads_from_an_escaped_or_owned_arg() {
            #[derive(Debug, Deserialize)]
            struct Id(
                #[serde(deserialize_with = "de_okx_message_arg_as_subscription_id")] SubscriptionId,
            );

            let want = SubscriptionId::from("trades|BTC-USDT");
            // An escape is unescaped into a scratch buffer, so the string is not borrowed.
            let escaped =
                serde_json::from_str::<Id>(r#"{"channel":"tr\u0061des","instId":"BTC-U\u0053DT"}"#)
                    .unwrap();
            assert_eq!(escaped.0, want);
            // A `Value` owns its strings.
            let owned = serde_json::from_value::<Id>(
                serde_json::json!({"channel": "trades", "instId": "BTC-USDT"}),
            )
            .unwrap();
            assert_eq!(owned.0, want);
        }

        #[test]
        fn test_okx_message_trades() {
            let input = r#"
            {
                "arg": {
                    "channel": "trades",
                    "instId": "BTC-USDT"
                },
                "data": [
                    {
                        "instId": "BTC-USDT",
                        "tradeId": "130639474",
                        "px": "42219.9",
                        "sz": "0.12060306",
                        "side": "buy",
                        "ts": "1630048897897"
                    }
                ]
            }
            "#;

            let actual = serde_json::from_str::<OkxTrades>(input);
            let expected: Result<OkxTrades, SocketError> = Ok(OkxTrades {
                subscription_id: SubscriptionId::from("trades|BTC-USDT"),
                data: vec![OkxTrade {
                    id: "130639474".to_string(),
                    price: dec!(42219.9),
                    amount: dec!(0.12060306),
                    side: Side::Buy,
                    time: timestamp_from_epoch_duration(Duration::from_millis(1630048897897))
                        .unwrap(),
                }],
            });

            match (actual, expected) {
                (Ok(actual), Ok(expected)) => {
                    assert_eq!(actual, expected, "TC failed")
                }
                (Err(_), Err(_)) => {
                    // Test passed
                }
                (actual, expected) => {
                    // Test failed
                    panic!(
                        "TC failed because actual != expected. \nActual: {actual:?}\nExpected: {expected:?}\n"
                    );
                }
            }
        }
    }
}
