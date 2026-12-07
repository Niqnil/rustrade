//! Binance spot's Order Amend Keep Priority (`order.amend.keepPriority`): what it can amend, and
//! how its answer is read.
//!
//! Binance lowers a working order's quantity in place: the order keeps its order id and its place
//! in the queue. Nothing else can be amended. Binance margin has no amend.

use super::shared::{answer_time, binance_filled_qty, unreadable_answer};
use crate::{
    error::UnindexedOrderError,
    order::{
        amend::{AmendAllowed, AmendPriority, AmendSupport, AmendTarget, Amended},
        id::{OrderId, VenueOrderId},
        state::Open,
    },
};
use binance_sdk::spot::websocket_api::OrderAmendKeepPriorityResponseResult;
use rust_decimal::Decimal;
use rustrade_instrument::{exchange::ExchangeId, instrument::name::InstrumentNameExchange};
use smol_str::format_smolstr;
use std::str::FromStr;
use tracing::warn;

/// What Binance spot's Order Amend Keep Priority can amend: see
/// [`BinanceSpot`](super::BinanceSpot)'s
/// [`amend_support`](crate::client::ExecutionClient::amend_support).
pub(super) const BINANCE_SPOT_AMEND: AmendSupport = AmendSupport {
    quantity: AmendAllowed::DecreaseOnly,
    priority: AmendPriority::KeptOnQuantityDecrease,
    ..AmendSupport::NONE
};

/// The answer to an amend, `amended` being the order as the amend was to leave it and
/// `filled_at_send` the quantity filled when it was sent.
///
/// An answer must name the order's id: without it, the amend's outcome is unknown. The price and
/// kind are the amend's, as an amend changes neither. A quantity or fill the answer does not
/// state readably is the amend's own: its new quantity, and the fill when it was sent, which the
/// account stream then brings up to date. So an amend a fill overtook, read without its fill,
/// looks live until the stream reports the order expired.
pub(super) fn read_amend_answer(
    instrument: &InstrumentNameExchange,
    amended: &AmendTarget,
    filled_at_send: Decimal,
    data: &OrderAmendKeepPriorityResponseResult,
) -> Result<Amended, UnindexedOrderError> {
    let Some(order) = data.amended_order.as_deref() else {
        return Err(unreadable_answer(
            ExchangeId::BinanceSpot,
            "amend answer has no amendedOrder",
        ));
    };
    let Some(order_id) = order.order_id else {
        return Err(unreadable_answer(
            ExchangeId::BinanceSpot,
            "amend answer has no orderId",
        ));
    };
    let order_id = OrderId(format_smolstr!("{order_id}"));
    let time_exchange = answer_time(
        ExchangeId::BinanceSpot,
        instrument,
        "amend_order",
        data.transact_time,
    );
    let filled = binance_filled_qty(
        ExchangeId::BinanceSpot,
        &order_id,
        order.executed_qty.as_deref(),
    )
    .unwrap_or(filled_at_send);
    let quantity = match order.qty.as_deref().map(Decimal::from_str) {
        Some(Ok(quantity)) => quantity,
        _ => {
            warn!(
                %order_id,
                qty = ?order.qty,
                "BinanceSpot amend answer has no readable qty: taking the amend's"
            );
            amended.quantity
        }
    };
    Ok(Amended::new(
        Open::new(VenueOrderId::Assigned(order_id), time_exchange, filled),
        amended.price,
        quantity,
        amended.kind,
        None,
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::{
        error::{AmendField, AmendRefusal, ConnectivityError, OrderError},
        order::{
            OrderKind, TimeInForce,
            amend::{AmendPatch, RequestAmend},
        },
    };
    use jiff::Timestamp;
    use rust_decimal_macros::dec;
    use rustrade_instrument::Side;

    fn target() -> AmendTarget {
        AmendTarget {
            side: Side::Buy,
            price: Some(dec!(30000)),
            quantity: dec!(0.003),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            reduce_only: None,
        }
    }

    fn amended_to(quantity: Decimal) -> AmendTarget {
        AmendTarget {
            quantity,
            ..target()
        }
    }

    fn answer(json: serde_json::Value) -> OrderAmendKeepPriorityResponseResult {
        serde_json::from_value(json).unwrap()
    }

    fn read(
        json: serde_json::Value,
        filled_at_send: Decimal,
    ) -> Result<Amended, UnindexedOrderError> {
        read_amend_answer(
            &InstrumentNameExchange::new("BTCUSDT"),
            &amended_to(dec!(0.002)),
            filled_at_send,
            &answer(json),
        )
    }

    /// The answer's order id, `transactTime`, `qty` and `executedQty` make the amended order; the
    /// price and kind are the amend's, and the order keeps its id.
    #[test]
    fn an_answer_is_read_as_the_order_it_amended() {
        let amended = read(
            serde_json::json!({
                "transactTime": 1_700_000_000_123_i64,
                "executionId": 3,
                "amendedOrder": {
                    "symbol": "BTCUSDT", "orderId": 7, "clientOrderId": "cid",
                    "price": "30000.00", "qty": "0.00200000", "executedQty": "0.00050000",
                    "status": "PARTIALLY_FILLED", "type": "LIMIT", "side": "BUY",
                },
            }),
            dec!(0.0001),
        )
        .unwrap();
        assert_eq!(
            amended,
            Amended::new(
                Open::new(
                    VenueOrderId::Assigned(OrderId::new("7")),
                    Timestamp::from_millisecond(1_700_000_000_123).unwrap(),
                    dec!(0.0005),
                ),
                Some(dec!(30000)),
                dec!(0.002),
                OrderKind::Limit,
                None,
            )
        );
    }

    /// An amend that left nothing to fill (Binance expires the order) is read as such: its fill
    /// is its quantity.
    #[test]
    fn an_answer_that_ended_the_order_leaves_nothing_to_fill() {
        let amended = read(
            serde_json::json!({
                "transactTime": 1_700_000_000_123_i64,
                "amendedOrder": {
                    "orderId": 7, "qty": "0.00200000", "executedQty": "0.00200000",
                    "status": "EXPIRED",
                },
            }),
            dec!(0.001),
        )
        .unwrap();
        assert_eq!(
            amended.open.quantity_remaining(amended.quantity),
            Decimal::ZERO
        );
    }

    /// The answer's quantity is the venue's word on the order and wins over the amend's: an
    /// answer stating another quantity is read as that quantity.
    #[test]
    fn an_answers_quantity_wins_over_the_amends() {
        let amended = read(
            serde_json::json!({
                "transactTime": 1_700_000_000_123_i64,
                "amendedOrder": { "orderId": 7, "qty": "0.00150000", "executedQty": "0" },
            }),
            Decimal::ZERO,
        )
        .unwrap();
        assert_eq!(amended.quantity, dec!(0.0015));
    }

    /// A quantity or fill the answer does not state is the amend's: its new quantity, and the
    /// fill when it was sent.
    #[test]
    fn an_answer_without_a_quantity_or_fill_takes_the_amends() {
        let amended = read(
            serde_json::json!({
                "transactTime": 1_700_000_000_123_i64,
                "amendedOrder": { "orderId": 7, "qty": "not a number" },
            }),
            dec!(0.001),
        )
        .unwrap();
        assert_eq!(amended.quantity, dec!(0.002));
        assert_eq!(amended.open.filled_quantity, dec!(0.001));
    }

    /// Without the amended order or its id, the answer says nothing of the outcome: unknown.
    #[test]
    fn an_answer_without_the_order_or_its_id_is_an_unknown_outcome() {
        for json in [
            serde_json::json!({ "transactTime": 1_700_000_000_123_i64 }),
            serde_json::json!({ "amendedOrder": { "qty": "0.002" } }),
        ] {
            assert!(
                matches!(
                    read(json.clone(), Decimal::ZERO),
                    Err(OrderError::Connectivity(ConnectivityError::Socket(_)))
                ),
                "{json}"
            );
        }
    }

    /// Only a quantity decrease is permitted, alone; the order keeps its id and, with it, its
    /// place in the queue.
    #[test]
    fn binance_spot_amends_only_lower_the_quantity() {
        let request = |patch: AmendPatch| {
            RequestAmend::new(
                VenueOrderId::Assigned(OrderId::new("7")),
                patch,
                target(),
                Decimal::ZERO,
            )
        };
        assert_eq!(
            BINANCE_SPOT_AMEND.permits(&request(AmendPatch::default().with_quantity(dec!(0.002)))),
            Ok(())
        );
        assert_eq!(
            BINANCE_SPOT_AMEND.permits(&request(AmendPatch::default().with_quantity(dec!(0.004)))),
            Err(AmendRefusal::Increase {
                field: AmendField::Quantity
            })
        );
        assert_eq!(
            BINANCE_SPOT_AMEND.permits(&request(AmendPatch::default().with_price(dec!(29000)))),
            Err(AmendRefusal::Unsupported {
                field: AmendField::Price
            })
        );
        assert_eq!(
            BINANCE_SPOT_AMEND.permits(&request(
                AmendPatch::default().with_trigger_price(dec!(29000))
            )),
            Err(AmendRefusal::Unsupported {
                field: AmendField::TriggerPrice
            })
        );
        const { assert!(BINANCE_SPOT_AMEND.keeps_id) };
        assert_eq!(
            BINANCE_SPOT_AMEND.priority,
            AmendPriority::KeptOnQuantityDecrease
        );
    }
}
