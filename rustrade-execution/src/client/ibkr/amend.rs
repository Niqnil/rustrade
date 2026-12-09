//! Amending a working IBKR order in place: IB's modify, and how its answer is read.
//!
//! IB modifies an order when `placeOrder` is sent again under the order's IB order id, from the
//! API client that placed it, carrying the whole order: the client builds it afresh from the
//! order as the amend leaves it, as it builds an open. IB sends no answer of its own to a modify.
//! When it makes one, it sends the order again (`openOrder`) with the new terms, then its status;
//! when it refuses one, it sends an error naming the order and leaves the order as it was. So the
//! amend is answered by the first of:
//! - the order sent again carrying the values the amend wrote, with a status saying IB has
//!   validated them: made. IB echoes a modify that reaches it while it still processes an
//!   earlier one with its requested terms and `PendingSubmit`, then makes or refuses it, up to
//!   seconds later, so such an echo does not answer;
//! - an error naming the order, or a status saying it filled or was cancelled: refused;
//! - neither within [`AMEND_ANSWER_TIMEOUT`], or the connection lost: unknown.
//!
//! A status other than filled or cancelled never answers it: one IB sent before it read the modify
//! can arrive after, and one sent after it made the modify repeats the order's state, not its
//! terms.

use super::{
    INFORMATIONAL_ORDER_CODES, is_transport_loss,
    order::{OrderContext, states_unvalidated_terms},
};
use crate::{
    error::{
        AmendField, AmendRefusal, ApiError, ConnectivityError, OrderError, UnindexedOrderError,
    },
    order::{
        OrderKind,
        amend::{AmendPatch, AmendSupport, AmendTarget},
    },
};
use ibapi::{
    orders::{OrderStatusKind, PlaceOrder},
    subscriptions::SubscriptionItem,
};
use jiff::tz::TimeZone;
use rust_decimal::Decimal;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// What [`IbkrClient`](super::IbkrClient) can amend: the price, the total quantity (up or down)
/// and the trigger price, several at once. The order keeps its IB order id. Its place in the
/// queue is up to the exchange IB routes it to, so it is not declared.
pub(super) const IBKR_AMEND: AmendSupport = AmendSupport::ALL;

/// How long an amend waits for IB to make or refuse it before its outcome is unknown.
pub(super) const AMEND_ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

/// The items `next` yields until `timeout` from now has passed, each read given the time left:
/// a bound on the whole sequence, where `next` bounds only one read. Ends at the deadline or when
/// `next` returns `None`.
pub(super) fn within<T>(
    timeout: Duration,
    mut next: impl FnMut(Duration) -> Option<T>,
) -> impl Iterator<Item = T> {
    let deadline = Instant::now() + timeout;
    std::iter::from_fn(move || {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        next(left)
    })
}

/// The data items `next` yields until `timeout` from now has passed, skipping notices: a notice
/// IB binds to the order without ending its subscription (a 399 carrying a warning) is logged and
/// read past. Each read is one item given the time left, so the notices count toward the bound;
/// ibapi's own data-only reader starts a full wait again after each notice it skips.
pub(super) fn data_within<T>(
    timeout: Duration,
    next: impl FnMut(Duration) -> Option<Result<SubscriptionItem<T>, ibapi::Error>>,
) -> impl Iterator<Item = Result<T, ibapi::Error>> {
    within(timeout, next).filter_map(|item| match item {
        Ok(SubscriptionItem::Data(data)) => Some(Ok(data)),
        Ok(SubscriptionItem::Notice(notice)) => {
            warn!(%notice, "IB notice during an amend");
            None
        }
        Err(error) => Some(Err(error)),
    })
}

/// What answered an amend sent to TWS.
#[derive(Debug)]
pub(super) enum AmendAnswer {
    /// IB sent the order again carrying the amend's values: the order's terms as IB now states
    /// them.
    Made(OrderContext),
    /// IB refused the amend, or the order ended first: it is unchanged.
    Refused(UnindexedOrderError),
    /// Nothing says whether IB made the amend.
    Unknown(ConnectivityError),
}

/// Refuses, before anything is sent, an amend of a trailing stop: the order would be sent again
/// with the stop it was placed with, while IB has since trailed it.
///
/// # Errors
/// [`AmendRefusal::NotOnKind`] for the first field `patch` sets.
pub(super) fn check_amendable(kind: &OrderKind, patch: &AmendPatch) -> Result<(), AmendRefusal> {
    match kind {
        OrderKind::TrailingStop { .. }
        | OrderKind::TrailingStopLimit { .. }
        | OrderKind::TrailingStopFixedLimit { .. } => Err(AmendRefusal::NotOnKind {
            field: patch.fields().next().unwrap_or(AmendField::Quantity),
        }),
        _ => Ok(()),
    }
}

/// Drive the subscription of an amend sent under IB order id `ib_order_id` to its answer.
///
/// `held` is the order as this client holds it, from which IB's order is read back, `patch` the
/// amend and `amended` the order as it leaves it. `session_zone` reads a good-till-date that names
/// no zone, as the account stream reads one.
pub(super) fn await_amend_answer<I>(
    events: I,
    ib_order_id: i32,
    held: &OrderContext,
    patch: &AmendPatch,
    amended: &AmendTarget,
    session_zone: Option<&TimeZone>,
) -> AmendAnswer
where
    I: IntoIterator<Item = Result<PlaceOrder, ibapi::Error>>,
{
    for event in events {
        match event {
            Ok(PlaceOrder::OpenOrder(data)) if data.order_id == ib_order_id => {
                if states_unvalidated_terms(&data.order_state.status) {
                    debug!(
                        ib_order_id,
                        status = ?data.order_state.status,
                        "IBKR order sent with terms it has not validated yet"
                    );
                    continue;
                }
                match held.with_terms_of(&data.order, session_zone) {
                    Ok(stated) if carries(&stated, patch, amended) => {
                        return AmendAnswer::Made(stated);
                    }
                    // An order IB sent before it read the modify.
                    Ok(_) => debug!(ib_order_id, "IBKR order sent without the amend's terms"),
                    Err(error) => {
                        warn!(ib_order_id, %error, "IBKR order sent during an amend does not read back");
                    }
                }
            }
            Ok(PlaceOrder::OrderStatus(status)) if status.order_id == ib_order_id => {
                match status.status {
                    OrderStatusKind::Filled => {
                        return AmendAnswer::Refused(OrderError::Rejected(
                            ApiError::OrderAlreadyFullyFilled,
                        ));
                    }
                    OrderStatusKind::Cancelled => {
                        return AmendAnswer::Refused(OrderError::Rejected(
                            ApiError::OrderAlreadyCancelled,
                        ));
                    }
                    // Any other status, `Inactive` included, which IB can send for an order still
                    // working after it refuses a modify: the error or the order sent again answers.
                    _ => {}
                }
            }
            Ok(_) => {}
            Err(error) => return answer_to_error(&error),
        }
    }

    AmendAnswer::Unknown(ConnectivityError::Timeout)
}

/// Whether `stated`, an order IB sent, carries each value `patch` wrote as `amended` has it.
/// Only those: IB states a field the amend did not write as it likes.
fn carries(stated: &OrderContext, patch: &AmendPatch, amended: &AmendTarget) -> bool {
    (patch.price.is_none() || stated.price == amended.price)
        && (patch.quantity.is_none() || stated.quantity == amended.quantity)
        && (patch.trigger_price.is_none() || trigger(&stated.kind) == trigger(&amended.kind))
}

/// The trigger price of `kind`, if it has one an amend can change.
fn trigger(kind: &OrderKind) -> Option<Decimal> {
    match kind {
        OrderKind::Stop { trigger_price }
        | OrderKind::StopLimit { trigger_price }
        | OrderKind::TakeProfit { trigger_price }
        | OrderKind::TakeProfitLimit { trigger_price } => Some(*trigger_price),
        _ => None,
    }
}

/// The answer an error ending an amend's subscription gives.
///
/// An error naming the order refuses the amend, but a notice IB sends for an order it holds
/// (399 before the session opens, 404 while it locates shares) says nothing of the amend, and
/// a lost connection leaves it unknown.
fn answer_to_error(error: &ibapi::Error) -> AmendAnswer {
    match error {
        ibapi::Error::Notice(notice) if INFORMATIONAL_ORDER_CODES.contains(&notice.code) => {
            AmendAnswer::Unknown(ConnectivityError::Socket(format!(
                "IB ended the amend's answer with [{}] {}: the amend's outcome is unknown",
                notice.code, notice.message
            )))
        }
        error if is_transport_loss(error) => {
            AmendAnswer::Unknown(ConnectivityError::Socket(error.to_string()))
        }
        // IB sends 104 for an order that has ended, cancelled as well as filled, so it says
        // only that the order is no longer live.
        ibapi::Error::Notice(notice) if notice.code == CANNOT_MODIFY_ENDED => {
            AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderNotLive(format!(
                "[{}] {}",
                notice.code, notice.message
            ))))
        }
        error => AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderRejected(
            error.to_string(),
        ))),
    }
}

/// IB's error 104, "Can't modify a filled order", which IB also sends for a cancelled order.
const CANNOT_MODIFY_ENDED: i32 = 104;

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::order::TimeInForce;
    use ibapi::orders::{Order as IbOrder, OrderData, OrderStatus};
    use rust_decimal_macros::dec;
    use rustrade_instrument::{Side, instrument::name::InstrumentNameExchange};

    const IB_ID: i32 = 7;

    fn held() -> OrderContext {
        OrderContext {
            instrument: InstrumentNameExchange::new("AAPL"),
            side: Side::Buy,
            price: Some(dec!(100)),
            quantity: dec!(10),
            kind: OrderKind::StopLimit {
                trigger_price: dec!(99),
            },
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
        }
    }

    fn target(context: &OrderContext) -> AmendTarget {
        AmendTarget {
            side: context.side,
            price: context.price,
            quantity: context.quantity,
            kind: context.kind,
            time_in_force: context.time_in_force,
            reduce_only: None,
        }
    }

    /// The stop-limit IB holds: `quantity` triggering at `trigger` with limit `price`.
    fn sent(price: f64, quantity: f64, trigger: f64) -> Result<PlaceOrder, ibapi::Error> {
        Ok(PlaceOrder::OpenOrder(OrderData {
            order_id: IB_ID,
            order: IbOrder {
                order_id: IB_ID,
                action: ibapi::orders::Action::Buy,
                order_type: "STP LMT".to_owned(),
                total_quantity: quantity,
                limit_price: Some(price),
                aux_price: Some(trigger),
                tif: ibapi::orders::TimeInForce::GoodTillCanceled,
                ..IbOrder::default()
            },
            ..OrderData::default()
        }))
    }

    fn status(kind: OrderStatusKind) -> Result<PlaceOrder, ibapi::Error> {
        Ok(PlaceOrder::OrderStatus(OrderStatus {
            order_id: IB_ID,
            status: kind,
            ..OrderStatus::default()
        }))
    }

    fn notice(code: i32, message: &str) -> Result<PlaceOrder, ibapi::Error> {
        Err(ibapi::Error::Notice(ibapi::Notice {
            request_id: Some(IB_ID),
            code,
            message: message.to_owned(),
            error_time: None,
            advanced_order_reject_json: String::new(),
        }))
    }

    fn answer(patch: AmendPatch, events: Vec<Result<PlaceOrder, ibapi::Error>>) -> AmendAnswer {
        let held = held();
        let amended = patch.apply(&target(&held), Decimal::ZERO).unwrap();
        await_amend_answer(events, IB_ID, &held, &patch, &amended, None)
    }

    #[test]
    fn the_order_sent_again_with_the_amends_values_makes_it() {
        let patch = AmendPatch::default()
            .with_price(dec!(101.5))
            .with_quantity(dec!(12))
            .with_trigger_price(dec!(100.25));
        match answer(patch, vec![sent(101.5, 12.0, 100.25)]) {
            AmendAnswer::Made(stated) => {
                assert_eq!(stated.price, Some(dec!(101.5)));
                assert_eq!(stated.quantity, dec!(12));
                assert_eq!(
                    stated.kind,
                    OrderKind::StopLimit {
                        trigger_price: dec!(100.25)
                    }
                );
            }
            other => panic!("expected Made, got {other:?}"),
        }
    }

    /// An order IB sent before it read the modify, a status, and another order's, even one
    /// carrying the amend's values, do not answer; the order carrying the amend's values does.
    #[test]
    fn only_the_order_carrying_the_amends_values_answers_it() {
        let other_order = || match sent(100.0, 8.0, 99.0) {
            Ok(PlaceOrder::OpenOrder(data)) => Ok(PlaceOrder::OpenOrder(OrderData {
                order_id: IB_ID + 1,
                ..data
            })),
            _ => unreachable!(),
        };
        let patch = AmendPatch::default().with_quantity(dec!(8));
        assert!(matches!(
            answer(patch, vec![other_order()]),
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));
        let events = vec![
            sent(100.0, 10.0, 99.0),
            status(OrderStatusKind::Submitted),
            other_order(),
            status(OrderStatusKind::Inactive),
            sent(100.0, 8.0, 99.0),
        ];
        assert!(matches!(
            answer(patch, events),
            AmendAnswer::Made(stated) if stated.quantity == dec!(8)
        ));
    }

    /// Each value the amend wrote must be carried; a value it did not write may differ.
    #[test]
    fn each_written_value_is_compared_and_no_other() {
        let price = AmendPatch::default().with_price(dec!(101));
        assert!(matches!(
            answer(price, vec![sent(101.0, 11.0, 98.0)]),
            AmendAnswer::Made(_)
        ));
        assert!(matches!(
            answer(price, vec![sent(100.5, 10.0, 99.0)]),
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));

        let trigger = AmendPatch::default().with_trigger_price(dec!(98));
        assert!(matches!(
            answer(trigger, vec![sent(101.0, 11.0, 98.0)]),
            AmendAnswer::Made(_)
        ));
        assert!(matches!(
            answer(trigger, vec![sent(100.0, 10.0, 99.0)]),
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));

        let quantity = AmendPatch::default().with_quantity(dec!(12));
        assert!(matches!(
            answer(quantity, vec![sent(101.0, 12.0, 98.0)]),
            AmendAnswer::Made(_)
        ));
        assert!(matches!(
            answer(quantity, vec![sent(100.0, 11.0, 99.0)]),
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));
    }

    /// An echo of the amend's values that IB has not validated yet (`PendingSubmit`,
    /// `ApiPending`) does not answer it: IB may still refuse it, or make it later.
    #[test]
    fn an_unvalidated_echo_does_not_answer_it() {
        let pending = |status: OrderStatusKind| match sent(100.0, 8.0, 99.0) {
            Ok(PlaceOrder::OpenOrder(data)) => Ok(PlaceOrder::OpenOrder(OrderData {
                order_state: ibapi::orders::OrderState {
                    status,
                    ..ibapi::orders::OrderState::default()
                },
                ..data
            })),
            _ => unreachable!(),
        };
        let patch = AmendPatch::default().with_quantity(dec!(8));
        for status in [OrderStatusKind::PendingSubmit, OrderStatusKind::ApiPending] {
            assert!(matches!(
                answer(patch, vec![pending(status.clone())]),
                AmendAnswer::Unknown(ConnectivityError::Timeout)
            ));
            assert!(matches!(
                answer(patch, vec![pending(status.clone()), sent(100.0, 8.0, 99.0)]),
                AmendAnswer::Made(stated) if stated.quantity == dec!(8)
            ));
            assert!(matches!(
                answer(
                    patch,
                    vec![
                        pending(status.clone()),
                        notice(201, "Order rejected - reason:Invalid Price")
                    ]
                ),
                AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderRejected(_)))
            ));
        }
    }

    #[test]
    fn an_error_naming_the_order_refuses_it() {
        let patch = AmendPatch::default().with_price(dec!(101));
        match answer(
            patch,
            vec![notice(
                105,
                "Order being modified does not match original order.",
            )],
        ) {
            AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderRejected(reason))) => {
                assert!(reason.contains("105"), "{reason}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        // 104 also answers an amend of a cancelled order, so it says only that the order ended.
        match answer(patch, vec![notice(104, "Can't modify a filled order.")]) {
            AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderNotLive(reason))) => {
                assert_eq!(reason, "[104] Can't modify a filled order.");
            }
            other => panic!("expected OrderNotLive, got {other:?}"),
        }
    }

    #[test]
    fn the_order_ending_first_refuses_it() {
        let patch = AmendPatch::default().with_price(dec!(101));
        assert!(matches!(
            answer(patch, vec![status(OrderStatusKind::Filled)]),
            AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderAlreadyFullyFilled))
        ));
        assert!(matches!(
            answer(patch, vec![status(OrderStatusKind::Cancelled)]),
            AmendAnswer::Refused(OrderError::Rejected(ApiError::OrderAlreadyCancelled))
        ));
    }

    /// Another order filling or being cancelled says nothing of this amend.
    #[test]
    fn another_orders_end_does_not_answer_it() {
        let patch = AmendPatch::default().with_price(dec!(101));
        let other = |kind: OrderStatusKind| match status(kind) {
            Ok(PlaceOrder::OrderStatus(status)) => Ok(PlaceOrder::OrderStatus(OrderStatus {
                order_id: IB_ID + 1,
                ..status
            })),
            _ => unreachable!(),
        };
        for kind in [OrderStatusKind::Filled, OrderStatusKind::Cancelled] {
            assert!(matches!(
                answer(patch, vec![other(kind.clone())]),
                AmendAnswer::Unknown(ConnectivityError::Timeout)
            ));
            assert!(matches!(
                answer(patch, vec![other(kind), sent(101.0, 10.0, 99.0)]),
                AmendAnswer::Made(stated) if stated.price == Some(dec!(101))
            ));
        }
    }

    /// A notice IB sends for an order it holds, a lost connection, and no answer at all leave
    /// the amend's outcome unknown.
    #[test]
    fn a_hold_notice_a_lost_connection_or_silence_leaves_it_unknown() {
        let patch = AmendPatch::default().with_price(dec!(101));
        for code in INFORMATIONAL_ORDER_CODES {
            assert!(matches!(
                answer(patch, vec![notice(*code, "held")]),
                AmendAnswer::Unknown(ConnectivityError::Socket(reason)) if reason.contains(&format!("[{code}]"))
            ));
        }
        assert!(matches!(
            answer(patch, vec![Err(ibapi::Error::ConnectionReset)]),
            AmendAnswer::Unknown(ConnectivityError::Socket(_))
        ));
        assert!(matches!(
            answer(patch, vec![status(OrderStatusKind::Submitted)]),
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));
    }

    /// Each read is given the time left, never more than the timeout, and the sequence ends at
    /// the deadline, or when a read yields nothing.
    #[test]
    fn within_bounds_the_whole_sequence() {
        let mut lefts = Vec::new();
        let read: Vec<u8> = within(Duration::from_secs(10), |left| {
            lefts.push(left);
            (lefts.len() < 3).then_some(1)
        })
        .collect();
        assert_eq!(read, vec![1, 1]);
        assert_eq!(lefts.len(), 3);
        assert!(lefts.windows(2).all(|pair| pair[1] <= pair[0]), "{lefts:?}");
        assert!(
            lefts
                .iter()
                .all(|left| *left > Duration::from_secs(9) && *left <= Duration::from_secs(10)),
            "{lefts:?}"
        );

        let mut reads = 0;
        let none: Vec<u8> = within(Duration::ZERO, |_| {
            reads += 1;
            Some(1)
        })
        .collect();
        assert!(none.is_empty());
        assert_eq!(reads, 0);
    }

    /// Notices are read past, but count toward the bound: a subscription that yields nothing but
    /// notices still ends at the deadline. Data and errors pass through in order.
    #[test]
    fn data_within_bounds_the_reads_notices_included() {
        let hold = || {
            Ok(SubscriptionItem::Notice(ibapi::Notice {
                request_id: Some(IB_ID),
                code: 399,
                message: "Warning: held".to_owned(),
                error_time: None,
                advanced_order_reject_json: String::new(),
            }))
        };
        let mut reads = 0;
        let started = Instant::now();
        let read: Vec<Result<u8, ibapi::Error>> = data_within(Duration::from_millis(30), |left| {
            reads += 1;
            std::thread::sleep(left.min(Duration::from_millis(5)));
            Some(hold())
        })
        .collect();
        assert!(read.is_empty());
        assert!(reads > 1, "{reads}");
        assert!(started.elapsed() < Duration::from_secs(1));

        let mut items = vec![
            Ok(SubscriptionItem::Data(1)),
            hold(),
            Err(ibapi::Error::ConnectionReset),
            Ok(SubscriptionItem::Data(2)),
        ]
        .into_iter();
        let read: Vec<Result<u8, ibapi::Error>> =
            data_within(Duration::from_secs(10), |_| items.next()).collect();
        assert!(
            matches!(
                read.as_slice(),
                [Ok(1), Err(ibapi::Error::ConnectionReset), Ok(2)]
            ),
            "{read:?}"
        );
    }

    #[test]
    fn a_trailing_stop_is_refused_and_other_kinds_pass() {
        let quantity = AmendPatch::default().with_quantity(dec!(5));
        let trailing = OrderKind::TrailingStopLimit {
            offset: dec!(1),
            offset_type: crate::order::TrailingOffsetType::Absolute,
            stop_price: dec!(99),
            limit_offset: dec!(0.5),
        };
        assert_eq!(
            check_amendable(&trailing, &quantity),
            Err(AmendRefusal::NotOnKind {
                field: AmendField::Quantity
            })
        );
        assert_eq!(check_amendable(&OrderKind::Limit, &quantity), Ok(()));
        assert_eq!(
            check_amendable(
                &OrderKind::Stop {
                    trigger_price: dec!(1)
                },
                &quantity
            ),
            Ok(())
        );
    }
}
