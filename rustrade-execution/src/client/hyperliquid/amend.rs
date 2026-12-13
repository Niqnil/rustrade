//! Amending a working order through Hyperliquid's `modify`, for both clients: what they declare,
//! the order a modify sends in place of the one it amends, and how its answer is read.
//!
//! A modify replaces the order: Hyperliquid cancels it, then places a new order under a new `oid`
//! with the same cloid, its size and fill restarted. Sent as the SDK sends it, without the
//! `always_place` flag, the new order of a limit modify is always post-only: a `Gtc` order comes
//! back `Alo`, and a price the market crosses is refused. And the cancel stands when the new
//! order is refused, for a post-only price the market crosses as for a size below the $10
//! minimum or a want of margin, so the order ends; the client refuses unsent a new order below
//! the minimum. A price too far from the reference price, and a modify sending a trigger order
//! that has already triggered (it rests as a limit order) as a trigger order, are refused before
//! the cancel, the order unchanged. Measured on testnet; see the clients' `amend_order`.

use super::{
    carried::CarriedFills,
    common::{CLOID_REQUIRED, WireKind, cid_to_cloid, classify_order, is_venue_message},
    error::{order_outcome_unknown, order_rejection},
    precision::{OrderPrecision, WireOrderError, wire_order},
};
use crate::{
    client::order_recovery::SharedKnownLiveOrders,
    error::{AmendRefusal, ApiError, OpenRefusal, OrderError, UnindexedOrderError},
    order::{
        OrderKind, TimeInForce, UnindexedOrderKey,
        amend::{AmendAllowed, AmendPriority, AmendSupport, AmendTarget, Amended, RequestAmend},
        id::{ClientOrderId, OrderId, VenueOrderId},
        state::Open,
    },
};
use hyperliquid_rust_sdk::{
    ClientModifyRequest, ClientOrderRequest, ExchangeDataStatus, ExchangeResponseStatus,
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use smol_str::format_smolstr;
use tracing::{debug, warn};

/// What both clients declare in
/// [`amend_support`](crate::client::ExecutionClient::amend_support): price, total quantity and
/// trigger price, any of them and together, under a new `oid`, the order losing its place in the
/// queue.
pub(super) const HYPERLIQUID_AMEND: AmendSupport = AmendSupport {
    price: AmendAllowed::Any,
    quantity: AmendAllowed::Any,
    trigger_price: AmendAllowed::Any,
    multi_field: true,
    keeps_id: false,
    priority: AmendPriority::Lost,
};

/// The least value, price times size, Hyperliquid takes for an order that is not reduce-only:
/// $10 for a perpetual and 10 of the quote for a spot pair, as its refusals read. Measured on
/// testnet: a reduce-only order below it is placed and modified.
const MINIMUM_ORDER_VALUE: Decimal = Decimal::TEN;

/// Why a limit order that is not post-only is not amended.
const NOT_POST_ONLY: &str = "Hyperliquid makes the order a modify places post-only, so this client \
     amends only a post-only (Alo) limit order: amending this one would change its time in force. \
     Cancel it and place a new one";

/// The prefix of the error Hyperliquid answers a modify with when it cancelled the order and then
/// refused the new one.
const NEW_ORDER_REFUSED: &str = "Error placing new order during modify: ";

/// Hyperliquid's answer to a modify of an order that has already ended.
const ORDER_ENDED: &str = "Cannot modify canceled or filled order";

/// What a modify carrying out an amend was sent for: the order it replaces and what the amend
/// leaves.
#[derive(Debug)]
pub(super) struct ModifyPlan {
    /// The order the amend applies to, as the venue addresses it.
    pub(super) oid: u64,
    /// The order as the amend leaves it.
    pub(super) amended: AmendTarget,
    /// What had filled when the amend was sent, which the new order's size leaves out.
    pub(super) filled: Decimal,
}

/// The modify that carries out `request`, an amend of the order under `cid` on `coin`, whose
/// market has `precision`, with what it was sent for; or why it is refused unsent, the order
/// unchanged.
///
/// The whole order is sent again, as a modify takes it:
/// - **What the amend changes** from the patch, and the rest from the order as tracked. Its
///   reduce-only flag must be known
///   ([`AmendRefusal::ReduceOnlyUnknown`] otherwise).
/// - **A limit order** only if it is post-only, which a modify keeps; one of another time in
///   force is refused ([`AmendRefusal::Venue`]), since the modify would make it post-only. Its
///   time in force must be known ([`AmendRefusal::TimeInForceUnknown`] otherwise).
/// - **A trigger order** carries no time in force to Hyperliquid, so its own, which a listing
///   does not report, is not needed.
/// - **Its size** is the new total less what had filled when the amend was sent: the new order
///   starts afresh. A fill that races the modify is not taken off, so the new order may then
///   hold more than the amend left to fill.
/// - **Its value**, that size times its price (the trigger price for a market trigger order), at
///   least Hyperliquid's minimum of 10 unless the order is reduce-only: a new order below it is
///   refused unsent ([`AmendRefusal::Venue`]). Hyperliquid would cancel the order and then refuse
///   the new one, ending the order, so a price change of a partly filled order with little left
///   would lose it.
/// - **Its cloid** is the order's own, so the venue reports the new order under the same client
///   order id.
/// - **The `oid`** the order now has: an order Hyperliquid has not named one for is refused.
///
/// A value off the market's precision is [`OrderError::InvalidPrecision`].
pub(super) fn plan_modify(
    request: &RequestAmend,
    cid: &ClientOrderId,
    coin: String,
    precision: &OrderPrecision,
) -> Result<(ModifyPlan, ClientModifyRequest), UnindexedOrderError> {
    let amended = HYPERLIQUID_AMEND
        .permits(request)
        .and_then(|()| request.amended())
        .map_err(OrderError::AmendRefused)?;
    let refuse = |reason: &str| OrderError::AmendRefused(AmendRefusal::Venue(reason.to_owned()));

    let wire_kind = match amended.kind {
        OrderKind::Limit => {
            match amended
                .known_time_in_force()
                .map_err(OrderError::AmendRefused)?
            {
                TimeInForce::GoodUntilCancelled { post_only: true } => {
                    WireKind::Limit { tif: "Alo" }
                }
                _ => return Err(refuse(NOT_POST_ONLY)),
            }
        }
        // A trigger order carries no time in force, so it goes out as one taken for every kind.
        kind => classify_order(kind, TimeInForce::GoodUntilCancelled { post_only: false })
            .map_err(|_| refuse("Hyperliquid does not take this order kind"))?,
    };
    let reduce_only = amended
        .known_reduce_only()
        .map_err(OrderError::AmendRefused)?;
    let size = amended.quantity - request.filled;
    let price = match wire_kind {
        WireKind::Trigger {
            trigger_price,
            is_market: true,
            ..
        } => Some(trigger_price),
        _ => amended.price,
    };
    if !reduce_only.is_reduce_only()
        && let Some(value) = price.map(|price| price.saturating_mul(size))
        && value < MINIMUM_ORDER_VALUE
    {
        return Err(refuse(&format!(
            "the order left would be worth {value}, below Hyperliquid's minimum of \
             {MINIMUM_ORDER_VALUE} for an order that is not reduce-only: Hyperliquid would cancel \
             the order and refuse the new one"
        )));
    }

    let oid = match &request.id {
        VenueOrderId::Assigned(OrderId(id)) => id
            .parse::<u64>()
            .map_err(|_| refuse("the venue order id is not a numeric Hyperliquid oid"))?,
        VenueOrderId::ClientAssigned => {
            return Err(refuse(
                "Hyperliquid has named no oid for this order yet, and a modify names the order \
                 by its oid",
            ));
        }
    };
    let cloid = cid_to_cloid(cid).ok_or_else(|| refuse(CLOID_REQUIRED))?;

    let wire =
        wire_order(precision, wire_kind, amended.price, size).map_err(|error| match error {
            WireOrderError::Precision(violation) => OrderError::InvalidPrecision(violation),
            WireOrderError::MissingPrice => refuse("the amended order has no limit price"),
        })?;

    let modify = ClientModifyRequest {
        oid,
        order: ClientOrderRequest {
            asset: coin,
            is_buy: amended.side == Side::Buy,
            reduce_only: reduce_only.is_reduce_only(),
            limit_px: wire.limit_px,
            sz: wire.sz,
            cloid: Some(cloid),
            order_type: wire.order_type,
        },
    };
    let plan = ModifyPlan {
        oid,
        amended,
        filled: request.filled,
    };
    Ok((plan, modify))
}

/// The amend's outcome, read from Hyperliquid's answer to the modify `plan` of the order the
/// venue addressed as `previous`.
///
/// - **`resting`** with the new `oid`: made, the order working under it, its fill what had filled
///   when the amend was sent.
/// - **`filled`**: made, and the new order filled at once, in part or in whole; its fill adds to
///   what had filled.
/// - **`waitingForFill` / `waitingForTrigger`**: made, the new order addressed by its cloid until
///   the venue names its `oid`.
/// - **An error starting "Error placing new order during modify: "**: Hyperliquid cancelled the
///   order and refused the new one, so the order ended:
///   [`OrderError::AmendEndedOrder`], with [`AmendRefusal::WouldTakeLiquidity`] for a post-only
///   price the market crosses and [`AmendRefusal::Venue`] with the venue's reason otherwise.
/// - **"Cannot modify canceled or filled order"**: the order had already ended, which the answer
///   does not say how: [`ApiError::OrderNotLive`]. Taken with the asset's index after it too, as
///   Hyperliquid appends it to some answers.
/// - **Any other error**, the whole request's or the order's: refused, the order unchanged, read
///   as a placement's refusal is.
/// - **`success`, or no status**: the outcome is unknown.
///
/// Hyperliquid's answer carries no timestamp, so the local clock stamps the order.
pub(super) fn read_modify_answer(
    response: ExchangeResponseStatus,
    plan: &ModifyPlan,
    previous: &VenueOrderId,
) -> Result<Amended, UnindexedOrderError> {
    let response = match response {
        ExchangeResponseStatus::Ok(response) => response,
        ExchangeResponseStatus::Err(reason) => {
            return Err(OrderError::Rejected(order_rejection(reason)));
        }
    };
    let amended = |id: VenueOrderId, filled: Decimal| {
        let open = Open::new(id, Timestamp::now(), filled);
        // A made modify always replaces the order, so the old oid is gone even while the new
        // one is not yet named.
        let previous_id = (!open.id.is_same_order_as(previous)).then(|| previous.clone());
        Amended::new(
            open,
            plan.amended.price,
            plan.amended.quantity,
            plan.amended.kind,
            previous_id,
        )
    };
    let assigned = |oid: u64| VenueOrderId::Assigned(OrderId(format_smolstr!("{oid}")));

    match response
        .data
        .and_then(|data| data.statuses.into_iter().next())
    {
        Some(ExchangeDataStatus::Resting(resting)) => {
            debug!(
                old = plan.oid,
                new = resting.oid,
                "Hyperliquid order modified"
            );
            Ok(amended(assigned(resting.oid), plan.filled))
        }
        Some(ExchangeDataStatus::Filled(filled)) => {
            let Some(total_sz) = super::common::parse_decimal(&filled.total_sz, "totalSz") else {
                return Err(order_outcome_unknown(
                    "answered the modify filled without a readable totalSz",
                ));
            };
            debug!(old = plan.oid, new = filled.oid, %total_sz, "Hyperliquid order modified and filled");
            Ok(amended(assigned(filled.oid), plan.filled + total_sz))
        }
        Some(ExchangeDataStatus::WaitingForFill | ExchangeDataStatus::WaitingForTrigger) => {
            Ok(amended(VenueOrderId::ClientAssigned, plan.filled))
        }
        Some(ExchangeDataStatus::Error(reason)) => Err(modify_refusal(reason)),
        Some(ExchangeDataStatus::Success) | None => Err(order_outcome_unknown(
            "answered the modify without its status",
        )),
    }
}

/// The error for a modify Hyperliquid answered with `reason`: see [`read_modify_answer`].
fn modify_refusal(reason: String) -> UnindexedOrderError {
    if let Some(refused) = reason.strip_prefix(NEW_ORDER_REFUSED) {
        warn!(%reason, "Hyperliquid cancelled the order it was asked to modify and refused the new one");
        let refusal = match order_rejection(refused.to_owned()) {
            ApiError::OpenRefused(OpenRefusal::WouldTakeLiquidity) => {
                AmendRefusal::WouldTakeLiquidity
            }
            _ => AmendRefusal::Venue(refused.to_owned()),
        };
        return OrderError::AmendEndedOrder(refusal);
    }
    if is_venue_message(&reason, ORDER_ENDED) {
        return OrderError::Rejected(ApiError::OrderNotLive(reason));
    }
    OrderError::Rejected(order_rejection(reason))
}

/// Record what the answer `state` to the modify `plan` of the order under `key` says: a made
/// amend moves the order to its new `oid`, carrying what had filled into it unless the account
/// stream already has; an amend that ended the order ends it.
pub(super) fn record_amend(
    known_live: &SharedKnownLiveOrders,
    carried: &CarriedFills,
    key: &UnindexedOrderKey,
    plan: &ModifyPlan,
    state: &Result<Amended, UnindexedOrderError>,
) {
    match state {
        Ok(amended) => {
            if let Some(oid) = amended
                .open
                .id
                .assigned()
                .and_then(|OrderId(oid)| oid.parse::<u64>().ok())
                && !plan.filled.is_zero()
            {
                carried.carry_if_absent(oid, plan.filled);
            }
            known_live
                .lock()
                .live(key, amended.quantity, amended.kind, &amended.open);
        }
        Err(OrderError::AmendEndedOrder(_)) => {
            known_live.lock().ended(&key.cid);
        }
        Err(_) => {}
    }
}

#[cfg(test)]
// Test code: panics on bad input are acceptable
#[allow(clippy::unwrap_used)]
pub(super) mod tests {
    use super::*;
    use crate::order::{amend::AmendPatch, request::ReduceOnly};
    use rust_decimal_macros::dec;

    const CID: &str = "6f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b";

    /// A price amend, by a tenth, of a post-only buy of `quantity` at `price` on `instrument`,
    /// resting under oid 8001 with nothing filled: for the clients' own tests.
    pub(in crate::client::hyperliquid) fn amend_request(
        exchange: rustrade_instrument::exchange::ExchangeId,
        instrument: &rustrade_instrument::instrument::name::InstrumentNameExchange,
        price: Decimal,
        quantity: Decimal,
    ) -> crate::order::request::OrderRequestAmend<
        rustrade_instrument::exchange::ExchangeId,
        &rustrade_instrument::instrument::name::InstrumentNameExchange,
    > {
        crate::order::OrderEvent {
            key: crate::order::OrderKey {
                exchange,
                instrument,
                strategy: crate::order::id::StrategyId::new("strategy"),
                cid: ClientOrderId::uuid(),
            },
            state: RequestAmend::new(
                VenueOrderId::Assigned(OrderId::new("8001")),
                AmendPatch::default().with_price(price * dec!(0.9)),
                AmendTarget {
                    side: Side::Buy,
                    price: Some(price),
                    quantity,
                    kind: OrderKind::Limit,
                    time_in_force: post_only(),
                    reduce_only: Some(ReduceOnly::No),
                },
                Decimal::ZERO,
            ),
        }
    }

    fn cid() -> ClientOrderId {
        ClientOrderId::new(CID)
    }

    fn post_only() -> TimeInForce {
        TimeInForce::GoodUntilCancelled { post_only: true }
    }

    /// A post-only buy of 0.02 ETH at 1600, 0.005 filled, resting under oid 8001.
    fn current() -> AmendTarget {
        AmendTarget {
            side: Side::Buy,
            price: Some(dec!(1600)),
            quantity: dec!(0.02),
            kind: OrderKind::Limit,
            time_in_force: post_only(),
            reduce_only: Some(ReduceOnly::No),
        }
    }

    fn request(current: AmendTarget, patch: AmendPatch) -> RequestAmend {
        RequestAmend::new(
            VenueOrderId::Assigned(OrderId::new("8001")),
            patch,
            current,
            dec!(0.005),
        )
    }

    fn plan(
        request: &RequestAmend,
    ) -> Result<(ModifyPlan, ClientModifyRequest), UnindexedOrderError> {
        plan_modify(request, &cid(), "ETH".to_owned(), &OrderPrecision::perp(4))
    }

    fn venue_refusal(
        result: Result<(ModifyPlan, ClientModifyRequest), UnindexedOrderError>,
    ) -> String {
        match result {
            Err(OrderError::AmendRefused(AmendRefusal::Venue(reason))) => reason,
            other => panic!("expected a refusal unsent, got {other:?}"),
        }
    }

    #[test]
    fn a_post_only_amend_sends_the_whole_order_with_its_cloid_and_the_size_left() {
        let patch = AmendPatch::default()
            .with_price(dec!(1590))
            .with_quantity(dec!(0.03));
        let (plan, modify) = plan(&request(current(), patch)).unwrap();

        assert_eq!(modify.oid, 8001);
        let order = &modify.order;
        assert_eq!(order.asset, "ETH");
        assert!(order.is_buy);
        assert!(!order.reduce_only);
        assert_eq!(order.limit_px, 1590.0);
        // The new total less what had filled: the new order starts afresh.
        assert_eq!(order.sz, 0.025);
        assert_eq!(order.cloid, cid_to_cloid(&cid()));
        assert!(matches!(
            &order.order_type,
            hyperliquid_rust_sdk::ClientOrder::Limit(limit) if limit.tif == "Alo"
        ));
        assert_eq!(plan.oid, 8001);
        assert_eq!(plan.filled, dec!(0.005));
        assert_eq!(plan.amended.quantity, dec!(0.03));
        assert_eq!(plan.amended.price, Some(dec!(1590)));
    }

    #[test]
    fn a_reduce_only_order_is_sent_reduce_only() {
        let current = AmendTarget {
            reduce_only: Some(ReduceOnly::Position),
            ..current()
        };
        let (_, modify) = plan(&request(
            current,
            AmendPatch::default().with_price(dec!(1590)),
        ))
        .unwrap();
        assert!(modify.order.reduce_only);
    }

    /// A modify makes a limit order post-only, so a limit order of any other time in force is
    /// refused unsent, rather than have its time in force changed.
    #[test]
    fn a_limit_order_that_is_not_post_only_is_refused_unsent() {
        for time_in_force in [
            TimeInForce::GoodUntilCancelled { post_only: false },
            TimeInForce::ImmediateOrCancel,
        ] {
            let current = AmendTarget {
                time_in_force,
                ..current()
            };
            let reason = venue_refusal(plan(&request(
                current,
                AmendPatch::default().with_price(dec!(1590)),
            )));
            assert_eq!(reason, NOT_POST_ONLY, "{time_in_force:?}");
        }
    }

    #[test]
    fn what_is_not_known_is_not_guessed() {
        let patch = AmendPatch::default().with_price(dec!(1590));
        let unknown_tif = AmendTarget {
            time_in_force: TimeInForce::Unreported,
            ..current()
        };
        assert!(matches!(
            plan(&request(unknown_tif, patch)),
            Err(OrderError::AmendRefused(AmendRefusal::TimeInForceUnknown))
        ));
        let unknown_reduce_only = AmendTarget {
            reduce_only: None,
            ..current()
        };
        assert!(matches!(
            plan(&request(unknown_reduce_only, patch)),
            Err(OrderError::AmendRefused(AmendRefusal::ReduceOnlyUnknown))
        ));
    }

    /// A trigger order carries no time in force to Hyperliquid, so one a listing reported without
    /// it is amended.
    #[test]
    fn a_trigger_order_is_amended_whatever_its_time_in_force() {
        let current = AmendTarget {
            side: Side::Sell,
            kind: OrderKind::StopLimit {
                trigger_price: dec!(1500),
            },
            price: Some(dec!(1490)),
            time_in_force: TimeInForce::Unreported,
            ..current()
        };
        let patch = AmendPatch::default()
            .with_trigger_price(dec!(1450))
            .with_price(dec!(1440));
        let (plan, modify) = plan(&request(current, patch)).unwrap();
        assert_eq!(modify.order.limit_px, 1440.0);
        assert!(matches!(
            &modify.order.order_type,
            hyperliquid_rust_sdk::ClientOrder::Trigger(trigger)
                if trigger.trigger_px == 1450.0 && !trigger.is_market && trigger.tpsl == "sl"
        ));
        assert_eq!(
            plan.amended.kind,
            OrderKind::StopLimit {
                trigger_price: dec!(1450)
            }
        );
    }

    /// Hyperliquid cancels the order before it checks the new one, so a new order below its $10
    /// minimum is refused unsent; 10 itself is sent. A reduce-only order is exempt, as on
    /// testnet.
    #[test]
    fn a_new_order_below_the_minimum_value_is_refused_unsent_unless_reduce_only() {
        // 0.005 of [`current`] has filled, so the new order is 0.006 at 1600: 9.6.
        let below = AmendPatch::default().with_quantity(dec!(0.011));
        let reason = venue_refusal(plan(&request(current(), below)));
        assert!(reason.contains("minimum"), "{reason}");
        // 0.008 at 1250: 10.
        let at = AmendPatch::default()
            .with_quantity(dec!(0.013))
            .with_price(dec!(1250));
        assert!(plan(&request(current(), at)).is_ok());

        let reduce_only = AmendTarget {
            reduce_only: Some(ReduceOnly::Position),
            ..current()
        };
        let (_, modify) = plan(&request(reduce_only, below)).unwrap();
        assert!(modify.order.reduce_only);
    }

    /// A market trigger order has no price of its own: its value is taken at its trigger price,
    /// at which the client sends it.
    #[test]
    fn a_market_trigger_orders_value_is_taken_at_its_trigger_price() {
        let stop = AmendTarget {
            side: Side::Sell,
            kind: OrderKind::Stop {
                trigger_price: dec!(1500),
            },
            price: None,
            time_in_force: TimeInForce::Unreported,
            ..current()
        };
        // 0.006 left at 1500: 9.
        let below = AmendPatch::default().with_quantity(dec!(0.011));
        venue_refusal(plan(&request(stop.clone(), below)));
        // 0.01 left at 1500: 15.
        let above = AmendPatch::default().with_quantity(dec!(0.015));
        assert!(plan(&request(stop, above)).is_ok());
    }

    #[test]
    fn an_order_without_a_numeric_oid_is_refused_unsent() {
        let patch = AmendPatch::default().with_price(dec!(1590));
        for id in [
            VenueOrderId::ClientAssigned,
            VenueOrderId::Assigned(OrderId::new("not-a-number")),
        ] {
            let request = RequestAmend::new(id.clone(), patch, current(), dec!(0.005));
            venue_refusal(plan(&request));
        }
    }

    #[test]
    fn a_value_off_the_markets_precision_is_refused_unsent() {
        let patch = AmendPatch::default().with_quantity(dec!(0.020051));
        assert!(matches!(
            plan(&request(current(), patch)),
            Err(OrderError::InvalidPrecision(_))
        ));
    }

    fn answer(status: serde_json::Value) -> ExchangeResponseStatus {
        serde_json::from_value(serde_json::json!({
            "status": "ok",
            "response": {"type": "order", "data": {"statuses": [status]}},
        }))
        .unwrap()
    }

    /// The outcome of a price amend of [`current`] to 1590, answered `status`.
    fn read(status: serde_json::Value) -> Result<Amended, UnindexedOrderError> {
        let request = request(current(), AmendPatch::default().with_price(dec!(1590)));
        let (plan, _) = plan(&request).unwrap();
        read_modify_answer(answer(status), &plan, &request.id)
    }

    #[test]
    fn a_resting_answer_names_the_new_oid_and_the_old_one() {
        let amended = read(serde_json::json!({"resting": {"oid": 8002}})).unwrap();
        assert_eq!(
            amended.open.id,
            VenueOrderId::Assigned(OrderId::new("8002"))
        );
        assert_eq!(
            amended.previous_id,
            Some(VenueOrderId::Assigned(OrderId::new("8001")))
        );
        assert_eq!(amended.open.filled_quantity, dec!(0.005));
        assert_eq!(amended.price, Some(dec!(1590)));
        assert_eq!(amended.quantity, dec!(0.02));
        assert_eq!(amended.kind, OrderKind::Limit);
    }

    #[test]
    fn a_filled_answer_adds_the_new_orders_fill_to_what_had_filled() {
        let amended =
            read(serde_json::json!({"filled": {"totalSz": "0.015", "avgPx": "1590", "oid": 8002}}))
                .unwrap();
        assert_eq!(
            amended.open.id,
            VenueOrderId::Assigned(OrderId::new("8002"))
        );
        assert_eq!(amended.open.filled_quantity, dec!(0.02));
    }

    #[test]
    fn a_waiting_answer_addresses_the_order_by_its_cloid() {
        let amended = read(serde_json::json!("waitingForTrigger")).unwrap();
        assert_eq!(amended.open.id, VenueOrderId::ClientAssigned);
        // The old oid is gone all the same, so the engine stops addressing the order by it.
        assert_eq!(
            amended.previous_id,
            Some(VenueOrderId::Assigned(OrderId::new("8001")))
        );
    }

    /// Seen on testnet: a modify of a stop-limit order that has triggered, sent as a trigger
    /// order, is refused before the cancel, and the order rests as it was.
    #[test]
    fn a_modify_refused_as_invalid_leaves_the_order_unchanged() {
        assert_eq!(
            read(serde_json::json!({"error": "Attempted to modify to invalid new order"})),
            Err(OrderError::Rejected(ApiError::OrderRejected(
                "Attempted to modify to invalid new order".to_owned()
            )))
        );
    }

    /// Seen on testnet: Hyperliquid cancels the order before it refuses the new one, so the
    /// order has ended.
    #[test]
    fn a_refused_new_order_ends_the_order() {
        assert_eq!(
            read(
                serde_json::json!({"error": "Error placing new order during modify: Post only \
                order would have immediately matched, bbo was 48062@48071."})
            ),
            Err(OrderError::AmendEndedOrder(
                AmendRefusal::WouldTakeLiquidity
            ))
        );
        assert_eq!(
            read(
                serde_json::json!({"error": "Error placing new order during modify: Order must \
                have minimum value of $10. asset=4"})
            ),
            Err(OrderError::AmendEndedOrder(AmendRefusal::Venue(
                "Order must have minimum value of $10. asset=4".to_owned()
            )))
        );
    }

    #[test]
    fn a_modify_of_an_ended_order_says_it_is_not_live() {
        assert_eq!(
            read(serde_json::json!({"error": ORDER_ENDED})),
            Err(OrderError::Rejected(ApiError::OrderNotLive(
                ORDER_ENDED.to_owned()
            )))
        );
    }

    #[test]
    fn any_other_refusal_leaves_the_order_and_a_silent_answer_is_unknown() {
        assert!(matches!(
            read(serde_json::json!({"error": "Price must be divisible by tick size."})),
            Err(OrderError::Rejected(ApiError::OrderRejected(_)))
        ));
        let request = request(current(), AmendPatch::default().with_price(dec!(1590)));
        let (plan, _) = plan(&request).unwrap();
        assert!(matches!(
            read_modify_answer(
                ExchangeResponseStatus::Err("User or API Wallet does not exist.".to_owned()),
                &plan,
                &request.id
            ),
            Err(OrderError::Rejected(_))
        ));
        let silent = read(serde_json::json!("success")).unwrap_err();
        assert!(silent.is_outcome_unknown(), "{silent:?}");
    }

    #[test]
    fn a_made_amend_moves_the_order_to_its_new_oid_carrying_what_had_filled() {
        let known_live = crate::client::order_recovery::KnownLiveOrders::shared(
            rustrade_instrument::exchange::ExchangeId::HyperliquidPerp,
        );
        let carried = CarriedFills::default();
        let key = UnindexedOrderKey {
            exchange: rustrade_instrument::exchange::ExchangeId::HyperliquidPerp,
            instrument: "ETH-USDC-PERP".into(),
            strategy: crate::order::id::StrategyId::new("s"),
            cid: cid(),
        };
        let request = request(current(), AmendPatch::default().with_price(dec!(1590)));
        let (plan, _) = plan(&request).unwrap();

        let made = read_modify_answer(
            answer(serde_json::json!({"resting": {"oid": 8002}})),
            &plan,
            &request.id,
        );
        record_amend(&known_live, &carried, &key, &plan, &made);
        assert_eq!(carried.get(8002), dec!(0.005));
        assert_eq!(
            known_live.lock().order_id_of(&cid()),
            Some(OrderId::new("8002"))
        );

        // What the account stream has already carried is not overwritten.
        carried.carry(8003, dec!(0.007));
        let made = read_modify_answer(
            answer(serde_json::json!({"resting": {"oid": 8003}})),
            &plan,
            &request.id,
        );
        record_amend(&known_live, &carried, &key, &plan, &made);
        assert_eq!(carried.get(8003), dec!(0.007));

        let ended: Result<Amended, UnindexedOrderError> = Err(OrderError::AmendEndedOrder(
            AmendRefusal::WouldTakeLiquidity,
        ));
        record_amend(&known_live, &carried, &key, &plan, &ended);
        assert!(!known_live.lock().contains(&cid()));
    }
}
