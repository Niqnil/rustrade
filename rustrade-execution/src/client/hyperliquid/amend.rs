//! Amending a working order through Hyperliquid's `modify`, for both clients: what they declare,
//! the order a modify sends in place of the one it amends, how its answer is read, and how a fill
//! racing it is taken off the new order ([`amend_by_modify`]).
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
    carried::{CarriedFills, carry_into_report},
    common::{
        CLOID_REQUIRED, WireKind, cancel_outcome, cancel_refusal, cid_to_cloid, classify_order,
        is_venue_message, order_update_to_order,
    },
    error::{map_order_error, order_outcome_unknown, order_rejection},
    order_recovery::fetch_record_by_oid,
    precision::{OrderPrecision, WireOrderError, wire_order},
};
use crate::{
    client::order_recovery::SharedKnownLiveOrders,
    error::{AmendRefusal, ApiError, OpenRefusal, OrderError, UnindexedOrderError},
    order::{
        OrderKind, TimeInForce, UnindexedOrderKey,
        amend::{
            AmendAllowed, AmendPatch, AmendPriority, AmendSupport, AmendTarget, Amended,
            RequestAmend,
        },
        id::{ClientOrderId, OrderId, VenueOrderId},
        state::{Cancelled, InactiveOrderState, Open, OrderState},
    },
};
use ethers::types::H160;
use hyperliquid_rust_sdk::{
    ClientCancelRequest, ClientModifyRequest, ClientOrderRequest, ExchangeClient,
    ExchangeDataStatus, ExchangeResponseStatus, InfoClient,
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
///   starts afresh. A fill that races the modify is taken off afterwards: see
///   [`amend_by_modify`].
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

/// What an amend through `modify` uses at the venue, shared by both clients.
pub(super) struct ModifyVenue<'a> {
    pub(super) exchange: &'a ExchangeClient,
    pub(super) info: &'a InfoClient,
    /// The wallet the orders are in, which `orderStatus` is asked about.
    pub(super) address: H160,
    pub(super) carried: &'a CarriedFills,
    pub(super) known_live: &'a SharedKnownLiveOrders,
}

/// Amend the order under `key` as `request` asks, through `modify` on `coin`, whose market has
/// `precision`. The modify is planned by [`plan_modify`], and its answer read by
/// [`read_modify_answer`] and recorded ([`record_amend`]) before anything else is awaited, as is a
/// correcting modify's; the answer is recorded last.
///
/// # A fill racing the modify
///
/// Hyperliquid sizes the new order as it is sent: the amended total less what had filled when the
/// amend was sent. A fill the old order takes before Hyperliquid cancels it is not taken off, so
/// the venue would then work more than the amended total. Once a modify has made a new order
/// resting under its `oid`, the client learns what the old order filled in the end: from the
/// account stream when it has read the modify, else from `orderStatus` of the old `oid` (one
/// request). When that is more than the amend was sized from:
/// - **What has filled reaches the amended total:** the new order is cancelled.
/// - **Otherwise** the new order is modified down to the amended total less that fill, with the
///   checks of any amend (the $10 minimum unless reduce-only, the market's precision).
///
/// The answer states what the venue then holds. When the cancel or the correcting modify is
/// refused or fails unsent, it states the order as the venue works it uncorrected: the amended
/// total plus the racing fill, with the old order's fill. When either has an unknown outcome (its
/// answer was lost or did not say), or the cancel finds the new order not live (filled or
/// cancelled, Hyperliquid does not say which), the amend answers [`OrderError::Connectivity`], as
/// for a modify of unknown outcome: only a lookup of the order can say what the venue holds. A
/// correcting modify Hyperliquid answers by cancelling the order and refusing the new one ends the
/// order ([`OrderError::AmendEndedOrder`]), as an amend's does. A fill racing the correcting
/// modify in turn is not corrected again: the answer states the quantity it leaves.
///
/// When the old order's fill cannot be learnt (the request fails, its record does not read as
/// cancelled or reads as filled less than the amend was sized from), or the new order is not yet
/// named (waiting for a fill or a trigger), the answer is the modify's as made, logged at `warn`
/// (at `debug` for a trigger order waiting for its trigger, which cannot fill before it).
pub(super) async fn amend_by_modify(
    venue: &ModifyVenue<'_>,
    key: &UnindexedOrderKey,
    request: &RequestAmend,
    coin: String,
    precision: &OrderPrecision,
) -> Result<Amended, UnindexedOrderError> {
    let (plan, modify) = plan_modify(request, &key.cid, coin.clone(), precision)?;
    let amended = send_modify(venue, key, modify, &plan, &request.id).await?;
    let settled = settle(venue, key, &plan, amended, coin, precision).await;
    // Each made modify was recorded as it was answered; this records what the answer states.
    if let Ok(settled) = &settled {
        venue
            .known_live
            .lock()
            .live(key, settled.quantity, settled.kind, &settled.open);
    }
    settled
}

/// Send `modify`, planned as `plan`, of the order under `key` the venue addressed as `previous`,
/// read its answer, and record it ([`record_amend`]) before anything else is awaited, so that an
/// amend dropped later leaves the order recorded as the venue holds it.
async fn send_modify(
    venue: &ModifyVenue<'_>,
    key: &UnindexedOrderKey,
    modify: ClientModifyRequest,
    plan: &ModifyPlan,
    previous: &VenueOrderId,
) -> Result<Amended, UnindexedOrderError> {
    let state = match venue.exchange.modify(modify, None).await {
        Ok(response) => read_modify_answer(response, plan, previous),
        Err(error) => {
            warn!(%error, cid = %key.cid, "Modify order failed");
            Err(map_order_error(error, &key.instrument))
        }
    };
    record_amend(venue.known_live, venue.carried, key, plan, &state);
    state
}

/// The amend `amended`, made by the modify `plan`, once a fill racing it is corrected: see
/// [`amend_by_modify`].
async fn settle(
    venue: &ModifyVenue<'_>,
    key: &UnindexedOrderKey,
    plan: &ModifyPlan,
    amended: Amended,
    coin: String,
    precision: &OrderPrecision,
) -> Result<Amended, UnindexedOrderError> {
    let Some((new_oid, replaced)) = replaced_fill(venue, key, plan, &amended).await else {
        return Ok(amended);
    };
    let raced = replaced - plan.filled;
    if raced.is_zero() {
        return Ok(amended);
    }
    let uncorrected = stated(amended.clone(), plan.amended.quantity + raced, replaced);
    warn!(
        cid = %key.cid,
        old = plan.oid,
        new = new_oid,
        %raced,
        "A fill raced a Hyperliquid modify: correcting the new order"
    );

    let left = plan.amended.quantity - replaced;
    if left <= Decimal::ZERO {
        let cancel = ClientCancelRequest {
            asset: coin,
            oid: new_oid,
        };
        return Ok(match venue.exchange.cancel(cancel, None).await {
            Ok(response) => match cancel_outcome(response) {
                Ok(()) => stated(amended, replaced, replaced),
                Err(reason) => {
                    warn!(%reason, cid = %key.cid, "Cancel of an oversized new order refused");
                    // Not live: filled or cancelled, which only a lookup of the order can say.
                    if matches!(cancel_refusal(reason), ApiError::OrderNotLive(_)) {
                        return Err(order_outcome_unknown(
                            "found the oversized new order a modify made not live",
                        ));
                    }
                    uncorrected
                }
            },
            Err(error) => {
                warn!(%error, cid = %key.cid, "Cancel of an oversized new order failed");
                let error = map_order_error(error, &key.instrument);
                // It may have been applied: only a lookup of the order can say what is left.
                if error.is_outcome_unknown() {
                    return Err(error);
                }
                uncorrected
            }
        });
    }

    // The order as the venue works it, amended to the total the caller asked for.
    let correction = RequestAmend::new(
        amended.open.id.clone(),
        AmendPatch::default().with_quantity(plan.amended.quantity),
        AmendTarget {
            quantity: plan.amended.quantity + raced,
            ..plan.amended.clone()
        },
        replaced,
    );
    let (correcting, modify) = match plan_modify(&correction, &key.cid, coin, precision) {
        Ok(planned) => planned,
        Err(error) => {
            warn!(?error, cid = %key.cid, "The oversized new order cannot be corrected");
            return Ok(uncorrected);
        }
    };
    match send_modify(venue, key, modify, &correcting, &amended.open.id).await {
        Ok(corrected) => {
            // One amend of the order the caller tracked, whatever came between.
            let corrected = Amended {
                previous_id: amended.previous_id.clone(),
                ..corrected
            };
            Ok(
                match replaced_fill(venue, key, &correcting, &corrected).await {
                    Some((_, filled)) => stated(
                        corrected,
                        correcting.amended.quantity + filled - correcting.filled,
                        filled,
                    ),
                    None => corrected,
                },
            )
        }
        Err(error @ OrderError::AmendEndedOrder(_)) => Err(error),
        // It may have been made: only a lookup of the order can say which one works and for how
        // much.
        Err(error) if error.is_outcome_unknown() => Err(error),
        Err(error) => {
            warn!(?error, cid = %key.cid, "The correcting modify was not made");
            Ok(uncorrected)
        }
    }
}

/// The new `oid` the modify `plan` made `amended` rest under, and what the order it replaced
/// filled in the end, which is recorded as carried into the new `oid`; `None` when the new order
/// is not resting under an `oid` (one filled at once has nothing left working; one not yet named
/// cannot be asked about, logged), or the fill cannot be learnt or reads as less than the amend
/// was sized from (logged).
async fn replaced_fill(
    venue: &ModifyVenue<'_>,
    key: &UnindexedOrderKey,
    plan: &ModifyPlan,
    amended: &Amended,
) -> Option<(u64, Decimal)> {
    if amended.open.filled_quantity != plan.filled {
        return None;
    }
    let Some(new_oid) = amended
        .open
        .id
        .assigned()
        .and_then(|OrderId(oid)| oid.parse::<u64>().ok())
    else {
        // A trigger order waits for its trigger as a matter of course, and cannot fill before it.
        if plan.amended.kind == OrderKind::Limit {
            warn!(cid = %key.cid, oid = plan.oid, "A Hyperliquid modify's new order is not yet named: a fill racing it is not checked");
        } else {
            debug!(cid = %key.cid, oid = plan.oid, "A Hyperliquid modify's new trigger order is not yet named");
        }
        return None;
    };
    let filled = match venue.carried.learnt(new_oid) {
        Some(filled) => filled,
        None => looked_up_fill(venue, key, plan).await?,
    };
    if filled < plan.filled {
        warn!(cid = %key.cid, oid = plan.oid, %filled, sized_from = %plan.filled, "The order a modify replaced reads as filled less than the amend was sized from");
        return None;
    }
    venue.carried.carry(new_oid, filled);
    Some((new_oid, filled))
}

/// What the order the modify `plan` replaced filled in the end, by `orderStatus` of its `oid`;
/// `None` when that cannot be learnt (logged).
async fn looked_up_fill(
    venue: &ModifyVenue<'_>,
    key: &UnindexedOrderKey,
    plan: &ModifyPlan,
) -> Option<Decimal> {
    let record = match fetch_record_by_oid(venue.info, venue.address, plan.oid).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            warn!(cid = %key.cid, oid = plan.oid, "Hyperliquid knows no order a modify replaced");
            return None;
        }
        Err(error) => {
            warn!(%error, cid = %key.cid, oid = plan.oid, "Lookup of the order a modify replaced failed");
            return None;
        }
    };
    let filled = order_update_to_order(
        &record.update,
        &record.terms,
        key.exchange,
        key.instrument.clone(),
    )
    .and_then(|mut report| {
        carry_into_report(&mut report, venue.carried.get(plan.oid));
        match report.order.state {
            OrderState::Inactive(InactiveOrderState::Cancelled(Cancelled {
                filled_quantity: Some(filled),
                ..
            })) => Some(filled),
            _ => None,
        }
    });
    if filled.is_none() {
        warn!(cid = %key.cid, oid = plan.oid, status = %record.update.status, "The order a modify replaced does not read as cancelled");
    }
    filled
}

/// `amended` stating `quantity` and `filled`.
fn stated(amended: Amended, quantity: Decimal, filled: Decimal) -> Amended {
    Amended {
        quantity,
        open: Open {
            filled_quantity: filled,
            ..amended.open
        },
        ..amended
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

    /// A fill racing a modify: the new order is corrected to the amended total, and the answer
    /// states what the venue holds.
    mod race {
        use super::*;
        use crate::client::{
            hyperliquid::common::info_tests::{exchange_client_against, info_client_against},
            order_recovery::KnownLiveOrders,
        };
        use crate::order::{OrderKey, id::StrategyId};
        use rustrade_instrument::{exchange::ExchangeId, instrument::name::InstrumentNameExchange};
        use serde_json::json;
        use std::{collections::HashMap, time::Duration};
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{body_partial_json, method, path},
        };

        /// The cloid the venue reports for [`CID`].
        const CLOID: &str = "0x6f1d2c3b4a5e4f608a7b9c0d1e2f3a4b";

        /// Answer a modify of `oid` with `status`.
        async fn modify_of(server: &MockServer, oid: u64, status: serde_json::Value) {
            Mock::given(method("POST"))
                .and(path("/exchange"))
                .and(body_partial_json(
                    json!({"action": {"modifies": [{"oid": oid}]}}),
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "status": "ok",
                    "response": {"type": "order", "data": {"statuses": [status]}},
                })))
                .mount(server)
                .await;
        }

        /// Answer `orderStatus` of `oid` with the record of an ETH buy at 1600 of `orig_sz`,
        /// cancelled with `sz` left.
        async fn cancelled(server: &MockServer, oid: u64, orig_sz: &str, sz: &str) {
            Mock::given(method("POST"))
                .and(path("/info"))
                .and(body_partial_json(
                    json!({"type": "orderStatus", "oid": oid}),
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "status": "order",
                    "order": {
                        "order": {
                            "coin": "ETH", "side": "B", "limitPx": "1600.0", "sz": sz, "oid": oid,
                            "timestamp": 1_790_000_000_000_u64, "triggerCondition": "N/A",
                            "isTrigger": false, "triggerPx": "0.0", "children": [],
                            "isPositionTpsl": false, "reduceOnly": false, "orderType": "Limit",
                            "origSz": orig_sz, "tif": "Alo", "cloid": CLOID
                        },
                        "status": "canceled",
                        "statusTimestamp": 1_790_000_001_000_u64
                    }
                })))
                .mount(server)
                .await;
        }

        /// Answer every cancel as applied.
        async fn cancels_applied(server: &MockServer) {
            Mock::given(method("POST"))
                .and(path("/exchange"))
                .and(body_partial_json(json!({"action": {"type": "cancel"}})))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    super::super::super::common::info_tests::cancel_answer(json!(["success"])),
                ))
                .mount(server)
                .await;
        }

        /// The actions the exchange endpoint was sent, and how many `orderStatus` requests.
        async fn sent(server: &MockServer) -> (Vec<serde_json::Value>, usize) {
            let requests = server.received_requests().await.unwrap_or_default();
            let actions = requests
                .iter()
                .filter(|request| request.url.path() == "/exchange")
                .map(|request| {
                    serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["action"]
                        .clone()
                })
                .collect();
            let lookups = requests
                .iter()
                .filter(|request| request.url.path() == "/info")
                .count();
            (actions, lookups)
        }

        /// Amend through `server` as `request` asks, `carried` holding what the account stream
        /// recorded.
        async fn amend(
            server: &MockServer,
            carried: &CarriedFills,
            request: &RequestAmend,
        ) -> (Result<Amended, UnindexedOrderError>, SharedKnownLiveOrders) {
            let known_live = KnownLiveOrders::shared(ExchangeId::HyperliquidPerp);
            let state = amend_recording(server, carried, &known_live, request).await;
            (state, known_live)
        }

        /// [`amend`], recording into `known_live`.
        async fn amend_recording(
            server: &MockServer,
            carried: &CarriedFills,
            known_live: &SharedKnownLiveOrders,
            request: &RequestAmend,
        ) -> Result<Amended, UnindexedOrderError> {
            let exchange =
                exchange_client_against(server.uri(), HashMap::from([("ETH".to_owned(), 1)])).await;
            let info = info_client_against(server.uri()).await;
            let venue = ModifyVenue {
                exchange: &exchange,
                info: &info,
                address: H160::zero(),
                carried,
                known_live,
            };
            let key = OrderKey {
                exchange: ExchangeId::HyperliquidPerp,
                instrument: InstrumentNameExchange::from("ETH-USDC-PERP"),
                strategy: StrategyId::new("strategy"),
                cid: cid(),
            };
            amend_by_modify(
                &venue,
                &key,
                request,
                "ETH".to_owned(),
                &OrderPrecision::perp(4),
            )
            .await
        }

        /// [`current`] moved to 1590: a new order of 0.015, 0.005 having filled.
        fn price_amend() -> RequestAmend {
            request(current(), AmendPatch::default().with_price(dec!(1590)))
        }

        fn oid(id: &str) -> VenueOrderId {
            VenueOrderId::Assigned(OrderId::new(id))
        }

        /// What `amended` states: its venue order id, the one it replaced, its quantity and fill.
        fn states(amended: &Amended) -> (VenueOrderId, Option<VenueOrderId>, Decimal, Decimal) {
            (
                amended.open.id.clone(),
                amended.previous_id.clone(),
                amended.quantity,
                amended.open.filled_quantity,
            )
        }

        /// Nothing raced: the answer is the modify's as made, and nothing is logged.
        #[tokio::test]
        async fn a_modify_no_fill_raced_stands() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            cancelled(&server, 8001, "0.02", "0.015").await;
            let carried = CarriedFills::default();
            let (log, _guard) = crate::test_log::capture_warnings();

            let (state, _) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(log.text(), "", "nothing raced, so nothing to warn of");

            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.02), dec!(0.005))
            );
            let (actions, lookups) = sent(&server).await;
            assert_eq!((actions.len(), lookups), (1, 1));
            assert_eq!(carried.learnt(8002), Some(dec!(0.005)));
        }

        /// A new limit order Hyperliquid answers waiting has no `oid` to look up, so a fill racing
        /// the modify goes unchecked: the amend stands as made, and that is logged at `warn`.
        #[tokio::test]
        async fn a_limit_order_not_yet_named_is_not_checked_and_warns() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!("waitingForFill")).await;
            let carried = CarriedFills::default();
            let (log, _guard) = crate::test_log::capture_warnings();

            let (state, _) = amend(&server, &carried, &price_amend()).await;

            assert!(
                log.text()
                    .contains("not yet named: a fill racing it is not checked"),
                "an unchecked limit order is warned of: {:?}",
                log.text()
            );
            assert_eq!(
                states(&state.unwrap()),
                (
                    VenueOrderId::ClientAssigned,
                    Some(oid("8001")),
                    dec!(0.02),
                    dec!(0.005)
                )
            );
            let (actions, lookups) = sent(&server).await;
            assert_eq!((actions.len(), lookups), (1, 0));
        }

        /// A new trigger order waits for its trigger as a matter of course and cannot fill before
        /// it, so nothing is warned of.
        #[tokio::test]
        async fn a_trigger_order_not_yet_named_is_not_warned_of() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!("waitingForTrigger")).await;
            let carried = CarriedFills::default();
            let stop_limit = AmendTarget {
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
            let (log, _guard) = crate::test_log::capture_warnings();

            let (state, _) = amend(&server, &carried, &request(stop_limit, patch)).await;

            assert_eq!(log.text(), "", "a waiting trigger order is not warned of");
            assert_eq!(state.unwrap().open.id, VenueOrderId::ClientAssigned);
            let (actions, lookups) = sent(&server).await;
            assert_eq!((actions.len(), lookups), (1, 0));
        }

        /// 0.007 more filled before the cancel: the new order of 0.015 is modified to the 0.008
        /// the amended total leaves.
        #[tokio::test]
        async fn a_raced_fill_is_taken_off_the_new_order() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(&server, 8002, json!({"resting": {"oid": 8003}})).await;
            cancelled(&server, 8001, "0.02", "0.008").await;
            cancelled(&server, 8002, "0.015", "0.015").await;
            let carried = CarriedFills::default();

            let (state, known_live) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8003"), Some(oid("8001")), dec!(0.02), dec!(0.012))
            );
            let (actions, _) = sent(&server).await;
            let [first, correction] = actions.as_slice() else {
                panic!("two modifies: {actions:?}");
            };
            assert_eq!(first["modifies"][0]["order"]["s"], "0.015");
            assert_eq!(correction["modifies"][0]["oid"], 8002);
            assert_eq!(correction["modifies"][0]["order"]["s"], "0.008");
            assert_eq!(correction["modifies"][0]["order"]["p"], "1590");
            assert_eq!(
                (carried.get(8002), carried.get(8003)),
                (dec!(0.012), dec!(0.012))
            );
            assert_eq!(
                known_live.lock().order_id_of(&cid()),
                Some(OrderId::new("8003"))
            );
        }

        /// A raced fill of exactly 1 is corrected too: the correction amends the order as the
        /// venue works it, 4 placed, to the amended total of 3, not 3 to 3.
        #[tokio::test]
        async fn a_raced_fill_of_one_is_taken_off_the_new_order() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(&server, 8002, json!({"resting": {"oid": 8003}})).await;
            cancelled(&server, 8001, "3", "1.5").await;
            cancelled(&server, 8002, "2.5", "2.5").await;
            let carried = CarriedFills::default();
            let three = AmendTarget {
                quantity: dec!(3),
                ..current()
            };
            let request = RequestAmend::new(
                oid("8001"),
                AmendPatch::default().with_price(dec!(1590)),
                three,
                dec!(0.5),
            );

            let (state, _) = amend(&server, &carried, &request).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8003"), Some(oid("8001")), dec!(3), dec!(1.5))
            );
            let (actions, _) = sent(&server).await;
            let [_, correction] = actions.as_slice() else {
                panic!("two modifies: {actions:?}");
            };
            assert_eq!(correction["modifies"][0]["order"]["s"], "1.5");
        }

        /// The correcting modify, or the cancel, fails after it was sent, so it may have been
        /// applied: the amend answers that its outcome is unknown, for a lookup to settle, and
        /// the order stays recorded under the new oid the first modify made.
        #[tokio::test]
        async fn a_correction_of_unknown_outcome_leaves_the_amend_unknown() {
            for cancel in [false, true] {
                let server = MockServer::start().await;
                modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
                let (request, fill_left) = if cancel {
                    let smaller =
                        request(current(), AmendPatch::default().with_quantity(dec!(0.012)));
                    (smaller, "0.007")
                } else {
                    (price_amend(), "0.008")
                };
                cancelled(&server, 8001, "0.02", fill_left).await;
                Mock::given(method("POST"))
                    .and(path("/exchange"))
                    .and(body_partial_json(if cancel {
                        json!({"action": {"type": "cancel"}})
                    } else {
                        json!({"action": {"modifies": [{"oid": 8002}]}})
                    }))
                    .respond_with(ResponseTemplate::new(502).set_body_string("Bad Gateway"))
                    .mount(&server)
                    .await;
                let carried = CarriedFills::default();

                let (state, known_live) = amend(&server, &carried, &request).await;

                assert!(
                    matches!(&state, Err(error) if error.is_outcome_unknown()),
                    "cancel {cancel}: {state:?}"
                );
                assert_eq!(
                    known_live.lock().order_id_of(&cid()),
                    Some(OrderId::new("8002")),
                    "cancel {cancel}"
                );
                let (actions, _) = sent(&server).await;
                let [_, correction] = actions.as_slice() else {
                    panic!("a modify, then the correction: {actions:?}");
                };
                assert_eq!(correction["type"] == "cancel", cancel, "{correction}");
            }
        }

        /// The cancel finds the new order not live: it filled or was cancelled meanwhile, which
        /// Hyperliquid does not say, so the amend answers that its outcome is unknown.
        #[tokio::test]
        async fn a_cancel_finding_the_new_order_not_live_leaves_the_amend_unknown() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            cancelled(&server, 8001, "0.02", "0.007").await;
            Mock::given(method("POST"))
                .and(path("/exchange"))
                .and(body_partial_json(json!({"action": {"type": "cancel"}})))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    super::super::super::common::info_tests::cancel_answer(
                        json!([{"error": "Order was never placed, already canceled, or filled."}]),
                    ),
                ))
                .mount(&server)
                .await;
            let carried = CarriedFills::default();
            let smaller = request(current(), AmendPatch::default().with_quantity(dec!(0.012)));

            let (state, _) = amend(&server, &carried, &smaller).await;

            assert!(
                matches!(&state, Err(error) if error.is_outcome_unknown()),
                "{state:?}"
            );
        }

        /// The correction is made but its own replaced order cannot be looked up: the answer
        /// states the corrected order, and what it carries is the 0.012 it was sized from.
        #[tokio::test]
        async fn a_correction_whose_lookup_fails_carries_what_it_was_sized_from() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(&server, 8002, json!({"resting": {"oid": 8003}})).await;
            cancelled(&server, 8001, "0.02", "0.008").await;
            let carried = CarriedFills::default();

            let (state, known_live) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8003"), Some(oid("8001")), dec!(0.02), dec!(0.012))
            );
            assert_eq!(carried.get(8003), dec!(0.012));
            assert_eq!(
                known_live.lock().order_id_of(&cid()),
                Some(OrderId::new("8003"))
            );
        }

        /// The cancel of a new order the raced fill leaves nothing to is refused: the answer
        /// states the order as the venue works it, 0.015 placed on 0.013 filled.
        #[tokio::test]
        async fn a_refused_cancel_leaves_the_venues_order() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            cancelled(&server, 8001, "0.02", "0.007").await;
            Mock::given(method("POST"))
                .and(path("/exchange"))
                .and(body_partial_json(json!({"action": {"type": "cancel"}})))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    super::super::super::common::info_tests::cancel_answer(
                        json!([{"error": "Cancel refused for this test."}]),
                    ),
                ))
                .mount(&server)
                .await;
            let carried = CarriedFills::default();
            let smaller = request(current(), AmendPatch::default().with_quantity(dec!(0.012)));

            let (state, known_live) = amend(&server, &carried, &smaller).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.020), dec!(0.013))
            );
            assert_eq!(
                known_live.lock().order_id_of(&cid()),
                Some(OrderId::new("8002"))
            );
        }

        /// A record of the replaced order showing less filled than the amend was sized from is
        /// not taken: the answer is the modify's as made, and what is carried stays.
        #[tokio::test]
        async fn a_record_below_what_the_amend_was_sized_from_is_not_taken() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            cancelled(&server, 8001, "0.02", "0.02").await;
            let carried = CarriedFills::default();

            let (state, _) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.02), dec!(0.005))
            );
            assert_eq!(sent(&server).await.0.len(), 1);
            assert_eq!(carried.get(8002), dec!(0.005));
        }

        /// An amend dropped while it looks up the replaced order, as a caller's timeout drops it,
        /// leaves the made modify recorded: the order under its new oid, carrying what had filled.
        /// Real time: the lookup is socket IO, which a paused clock would skip past.
        #[tokio::test]
        async fn an_amend_dropped_after_its_modify_leaves_the_modify_recorded() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            Mock::given(method("POST"))
                .and(path("/info"))
                .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
                .mount(&server)
                .await;
            let carried = CarriedFills::default();
            let known_live = KnownLiveOrders::shared(ExchangeId::HyperliquidPerp);

            let dropped = tokio::time::timeout(
                Duration::from_secs(2),
                amend_recording(&server, &carried, &known_live, &price_amend()),
            )
            .await;

            assert!(dropped.is_err(), "the lookup should still be waiting");
            assert_eq!(
                known_live.lock().order_id_of(&cid()),
                Some(OrderId::new("8002"))
            );
            assert_eq!(carried.get(8002), dec!(0.005));
        }

        /// A fill racing the correcting modify in turn is stated, not corrected again.
        #[tokio::test]
        async fn a_fill_racing_the_correction_is_stated() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(&server, 8002, json!({"resting": {"oid": 8003}})).await;
            cancelled(&server, 8001, "0.02", "0.008").await;
            cancelled(&server, 8002, "0.015", "0.014").await;
            let carried = CarriedFills::default();

            let (state, _) = amend(&server, &carried, &price_amend()).await;

            // 0.008 placed on 0.013 filled.
            assert_eq!(
                states(&state.unwrap()),
                (oid("8003"), Some(oid("8001")), dec!(0.021), dec!(0.013))
            );
            assert_eq!(sent(&server).await.0.len(), 2);
            assert_eq!(carried.get(8003), dec!(0.013));
        }

        /// The account stream has already read the modify: what it recorded is taken, and
        /// `orderStatus` is not asked.
        #[tokio::test]
        async fn what_the_stream_recorded_is_taken_without_a_lookup() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(&server, 8002, json!({"resting": {"oid": 8003}})).await;
            let carried = CarriedFills::default();
            carried.carry(8002, dec!(0.012));
            carried.carry(8003, dec!(0.012));

            let (state, _) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8003"), Some(oid("8001")), dec!(0.02), dec!(0.012))
            );
            let (actions, lookups) = sent(&server).await;
            assert_eq!((actions.len(), lookups), (2, 0));
        }

        /// What filled, 0.013, reaches the amended total of 0.012: the new order is cancelled,
        /// and the order ends filled.
        #[tokio::test]
        async fn a_new_order_the_raced_fill_leaves_nothing_to_is_cancelled() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            cancelled(&server, 8001, "0.02", "0.007").await;
            cancels_applied(&server).await;
            let carried = CarriedFills::default();
            let smaller = request(current(), AmendPatch::default().with_quantity(dec!(0.012)));

            let (state, known_live) = amend(&server, &carried, &smaller).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.013), dec!(0.013))
            );
            assert!(!known_live.lock().contains(&cid()), "the order ended");
            let (actions, _) = sent(&server).await;
            let [_, cancel] = actions.as_slice() else {
                panic!("a modify, then a cancel: {actions:?}");
            };
            assert_eq!(cancel["cancels"][0]["o"], 8002);
        }

        /// A correction below Hyperliquid's minimum is refused unsent: the answer states the
        /// order the venue works, 0.015 placed on 0.0195 filled.
        #[tokio::test]
        async fn an_uncorrectable_new_order_is_stated_as_the_venue_works_it() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            cancelled(&server, 8001, "0.02", "0.0005").await;
            let carried = CarriedFills::default();

            let (state, _) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.0345), dec!(0.0195))
            );
            assert_eq!(sent(&server).await.0.len(), 1);
        }

        /// A correcting modify whose new order Hyperliquid refuses, having cancelled the order,
        /// ends the order.
        #[tokio::test]
        async fn a_correction_that_ends_the_order_ends_it() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(
                &server,
                8002,
                json!({"error": "Error placing new order during modify: Insufficient margin"}),
            )
            .await;
            cancelled(&server, 8001, "0.02", "0.008").await;
            let carried = CarriedFills::default();

            let (state, known_live) = amend(&server, &carried, &price_amend()).await;

            assert_eq!(
                state,
                Err(OrderError::AmendEndedOrder(AmendRefusal::Venue(
                    "Insufficient margin".to_owned()
                )))
            );
            assert!(!known_live.lock().contains(&cid()));
        }

        /// A correcting modify the venue refuses otherwise leaves the order as it works it
        /// uncorrected; so does a failed lookup leave the modify's answer as made.
        #[tokio::test]
        async fn a_refused_correction_or_a_failed_lookup_leaves_the_venues_order() {
            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            modify_of(&server, 8002, json!({"error": "Price too far from oracle"})).await;
            cancelled(&server, 8001, "0.02", "0.008").await;
            let (state, _) = amend(&server, &CarriedFills::default(), &price_amend()).await;
            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.027), dec!(0.012))
            );

            let server = MockServer::start().await;
            modify_of(&server, 8001, json!({"resting": {"oid": 8002}})).await;
            let carried = CarriedFills::default();
            let (state, _) = amend(&server, &carried, &price_amend()).await;
            assert_eq!(
                states(&state.unwrap()),
                (oid("8002"), Some(oid("8001")), dec!(0.02), dec!(0.005))
            );
            assert_eq!(carried.get(8002), dec!(0.005));
        }
    }
}
