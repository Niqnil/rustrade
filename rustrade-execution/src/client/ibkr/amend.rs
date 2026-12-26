//! Amending a working IBKR order in place: IB's modify, and how its answer is read.
//!
//! IB modifies an order when `placeOrder` is sent again under the order's IB order id, from the API
//! client that placed it, carrying the whole order: the client builds it afresh from the order as
//! the amend leaves it, as it builds an open. IB sends no answer of its own to a modify. When it
//! makes one, it sends the order again (`openOrder`) with the new terms, then its status; when it
//! refuses one, it mostly sends an error naming the order and leaves the order as it was. But IB
//! echoes the new terms before it has decided: a modify of an order working at the exchange is
//! first echoed `PreSubmitted`, then `Submitted` once made. A modify IB's price check refuses is
//! echoed `PreSubmitted` too, then IB cancels the order (`PendingCancel`), echoes the new terms
//! `Submitted`, sends the refusal (201, "too late to replace") and ends the order `Cancelled`. So
//! the amend is answered by the first of:
//! - the order sent again carrying the values the amend wrote as `Submitted`, before IB began
//!   cancelling it: made;
//! - an echo of those values in another status IB has validated (`PreSubmitted`, as for an order
//!   IB holds: a stop waiting for its trigger, or any order outside the session), followed by
//!   nothing saying otherwise for [`AMEND_SETTLE`]: made;
//! - an error naming the order, or a status saying it filled or was cancelled: refused. Once IB
//!   began cancelling the order (`PendingCancel`) during the amend, the order ended with the
//!   refusal;
//! - none of these within [`AMEND_ANSWER_TIMEOUT`], or the connection lost: unknown.
//!
//! An echo IB has not validated (`PendingSubmit`, `ApiPending`: a modify that reaches IB while it
//! still processes an earlier one, made or refused up to seconds later) never answers it, nor
//! does a status other than filled, cancelled or cancelling: one IB sent before it read the modify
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

/// How long an echo of an amend's values in a status other than `Submitted` waits for IB to say
/// more before it answers the amend made: IB began cancelling a working order whose modify its
/// price check refused about 200 ms after such an echo, and makes a modify of a working order
/// `Submitted` about 200 ms after it. An order IB holds is never `Submitted`, so its amend is
/// answered this long after its echo, or sooner when [`AMEND_ANSWER_TIMEOUT`] passes first.
pub(super) const AMEND_SETTLE: Duration = Duration::from_secs(1);

/// Reads the answer to an amend from `next`, IB's answers under the order's IB order id, each
/// read given the time it may wait, until `reader` has one: within `timeout`, and within `settle`
/// of the first echo of the amend's values that does not answer it at once, unless IB begins
/// cancelling the order meanwhile. `now` is the clock both bounds are measured on. A notice IB
/// binds to the order without ending its subscription (a 399 carrying a warning) is logged and
/// read past, counting toward both bounds.
///
/// When the bound passes, the answer is what the reader holds ([`AmendReader::finish`]). When
/// `next` yields nothing before it, the subscription ended, and the amend's outcome is unknown.
fn read_amend_answer(
    mut reader: AmendReader<'_>,
    timeout: Duration,
    settle: Duration,
    mut now: impl FnMut() -> Instant,
    mut next: impl FnMut(Duration) -> Option<Result<SubscriptionItem<PlaceOrder>, ibapi::Error>>,
) -> AmendAnswer {
    let deadline = now() + timeout;
    let mut settle_by = None;
    loop {
        let until = match settle_by {
            Some(settle_by) if reader.settling() => deadline.min(settle_by),
            _ => deadline,
        };
        let left = until.saturating_duration_since(now());
        if left.is_zero() {
            return reader.finish();
        }
        let event = match next(left) {
            None if now() < until => {
                return AmendAnswer::Unknown(ConnectivityError::Socket(
                    "IB's answer to the amend ended before it answered".to_owned(),
                ));
            }
            None => return reader.finish(),
            Some(Ok(SubscriptionItem::Data(data))) => Ok(data),
            Some(Ok(SubscriptionItem::Notice(notice))) => {
                warn!(%notice, "IB notice during an amend");
                continue;
            }
            // Frames of the answer were lost, so whether IB made the amend is not known.
            Some(Ok(SubscriptionItem::Gap(gap))) => {
                return AmendAnswer::Unknown(ConnectivityError::Socket(format!(
                    "IB's answer to the amend lost frames ({gap})"
                )));
            }
            Some(Err(error)) => Err(error),
        };
        if let Some(answer) = reader.read(event) {
            return answer;
        }
        if settle_by.is_none() && reader.settling() {
            settle_by = Some(now() + settle);
        }
    }
}

/// What answered an amend sent to TWS.
#[derive(Debug)]
pub(super) enum AmendAnswer {
    /// IB sent the order again carrying the amend's values: the order's terms as IB now states
    /// them.
    Made(OrderContext),
    /// IB refused the amend, or the order ended first: the error says whether the order is
    /// unchanged or ended with the refusal ([`OrderError::AmendEndedOrder`]).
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

/// Reads IB's answers to an amend sent under IB order id `ib_order_id`, one at a time, to the
/// amend's answer, as the [module](self) describes. Time is the caller's: see
/// [`read_amend_answer`].
pub(super) struct AmendReader<'a> {
    ib_order_id: i32,
    /// The order as this client holds it, from which IB's order is read back.
    held: &'a OrderContext,
    patch: &'a AmendPatch,
    /// The order as the amend leaves it.
    amended: &'a AmendTarget,
    /// Reads a good-till-date that names no zone, as the account stream reads one.
    session_zone: Option<&'a TimeZone>,
    /// The latest echo of the amend's values that did not answer it at once.
    echoed: Option<OrderContext>,
    /// Whether IB began cancelling the order during the amend.
    cancelling: bool,
}

impl<'a> AmendReader<'a> {
    pub(super) fn new(
        ib_order_id: i32,
        held: &'a OrderContext,
        patch: &'a AmendPatch,
        amended: &'a AmendTarget,
        session_zone: Option<&'a TimeZone>,
    ) -> Self {
        Self {
            ib_order_id,
            held,
            patch,
            amended,
            session_zone,
            echoed: None,
            cancelling: false,
        }
    }

    /// Reads the amend's answer from `next`, the subscription's reads given the time each may
    /// wait, within [`AMEND_ANSWER_TIMEOUT`] and [`AMEND_SETTLE`], as [`read_amend_answer`]
    /// describes.
    pub(super) fn await_answer(
        self,
        next: impl FnMut(Duration) -> Option<Result<SubscriptionItem<PlaceOrder>, ibapi::Error>>,
    ) -> AmendAnswer {
        read_amend_answer(self, AMEND_ANSWER_TIMEOUT, AMEND_SETTLE, Instant::now, next)
    }

    /// The answer `event` gives the amend, if it gives one.
    fn read(&mut self, event: Result<PlaceOrder, ibapi::Error>) -> Option<AmendAnswer> {
        let ib_order_id = self.ib_order_id;
        match event {
            Ok(PlaceOrder::OpenOrder(data)) if data.order.order_id == ib_order_id => {
                let status = &data.order_state.status;
                if is_cancelling(status) {
                    self.cancelling = true;
                    return None;
                }
                if states_unvalidated_terms(status) {
                    debug!(
                        ib_order_id,
                        ?status,
                        "IBKR order sent with terms it has not validated yet"
                    );
                    return None;
                }
                match self.held.with_terms_of(&data.order, self.session_zone) {
                    Ok(stated) if carries(&stated, self.patch, self.amended) => {
                        if self.cancelling {
                            debug!(
                                ib_order_id,
                                "IBKR order sent with the amend's terms while IB cancels it"
                            );
                        } else if *status == OrderStatusKind::Submitted {
                            return Some(AmendAnswer::Made(stated));
                        } else {
                            self.echoed = Some(stated);
                        }
                    }
                    // An order IB sent before it read the modify.
                    Ok(_) => debug!(ib_order_id, "IBKR order sent without the amend's terms"),
                    Err(error) => {
                        warn!(ib_order_id, %error, "IBKR order sent during an amend does not read back");
                    }
                }
                None
            }
            Ok(PlaceOrder::OrderStatus(status)) if status.order_id == ib_order_id => {
                match status.status {
                    OrderStatusKind::Filled => Some(AmendAnswer::Refused(OrderError::Rejected(
                        ApiError::OrderAlreadyFullyFilled,
                    ))),
                    OrderStatusKind::Cancelled if self.cancelling => Some(AmendAnswer::Refused(
                        OrderError::AmendEndedOrder(AmendRefusal::Venue(
                            "the order was cancelled while the amend awaited its answer".to_owned(),
                        )),
                    )),
                    OrderStatusKind::Cancelled => Some(AmendAnswer::Refused(OrderError::Rejected(
                        ApiError::OrderAlreadyCancelled,
                    ))),
                    ref kind if is_cancelling(kind) => {
                        self.cancelling = true;
                        None
                    }
                    // Any other status, `Inactive` included: the error or the order sent again
                    // answers.
                    _ => None,
                }
            }
            Ok(_) => None,
            Err(error) => Some(self.answer_to_error(&error)),
        }
    }

    /// Whether an echo of the amend's values waits to answer it, IB not cancelling the order.
    fn settling(&self) -> bool {
        self.echoed.is_some() && !self.cancelling
    }

    /// The answer when nothing more comes: made, as the echo of the amend's values states it,
    /// unless IB began cancelling the order, which leaves the outcome unknown, as does no echo.
    fn finish(self) -> AmendAnswer {
        match self.echoed {
            Some(stated) if !self.cancelling => AmendAnswer::Made(stated),
            _ => AmendAnswer::Unknown(ConnectivityError::Timeout),
        }
    }

    /// The answer an error ending an amend's subscription gives.
    ///
    /// An error naming the order refuses the amend. Once IB began cancelling the order, only an
    /// error saying the order ended answers so, with the order ended: 201, which IB sent as
    /// "Order has been cancelled already, too late to replace", and 104. A cancel may still fail
    /// then, so another error leaves the outcome unknown. IB sends 201 for any refusal, so a 201
    /// refusing the amend for another reason while this client's own cancel is pending is
    /// answered so too, though that cancel may then fail; its text is not matched, as IB words
    /// it as it likes. A notice IB sends for an order it holds
    /// (399 before the session opens, 404 while it locates shares) says nothing of the amend, and
    /// a lost connection leaves it unknown.
    fn answer_to_error(&self, error: &ibapi::Error) -> AmendAnswer {
        match error {
            ibapi::Error::Notice(notice) if INFORMATIONAL_ORDER_CODES.contains(&notice.code) => {
                AmendAnswer::Unknown(ConnectivityError::Socket(format!(
                    "IB ended the amend's answer with [{}] {}: the amend's outcome is unknown",
                    notice.code, notice.message
                )))
            }
            // ibapi has shut down or given up reconnecting: the answer will not come, and the
            // same client cannot retry, as a send failing so reports.
            ibapi::Error::Shutdown | ibapi::Error::ConnectionFailed => {
                AmendAnswer::Unknown(ConnectivityError::Closed(error.to_string()))
            }
            error if is_transport_loss(error) => {
                AmendAnswer::Unknown(ConnectivityError::Socket(error.to_string()))
            }
            ibapi::Error::Notice(notice)
                if self.cancelling
                    && (notice.code == ORDER_REJECTED || notice.code == CANNOT_MODIFY_ENDED) =>
            {
                AmendAnswer::Refused(OrderError::AmendEndedOrder(AmendRefusal::Venue(
                    error.to_string(),
                )))
            }
            error if self.cancelling => AmendAnswer::Unknown(ConnectivityError::Socket(format!(
                "IB answered the amend of an order it is cancelling with {error}: whether the \
                 order ended is unknown"
            ))),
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
}

/// Whether `status` says IB is cancelling the order: `PendingCancel`, or `ApiCancelled` for a
/// cancel sent before IB acknowledged the order.
fn is_cancelling(status: &OrderStatusKind) -> bool {
    matches!(
        status,
        OrderStatusKind::PendingCancel | OrderStatusKind::ApiCancelled
    )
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

/// IB's error 104, "Can't modify a filled order", which IB also sends for a cancelled order.
const CANNOT_MODIFY_ENDED: i32 = 104;

/// IB's error 201, "Order rejected - reason: ...".
const ORDER_REJECTED: i32 = 201;

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::client::ibkr::order::IbAlgoFields;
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
            algo: IbAlgoFields::default(),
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
            order: IbOrder {
                order_id: IB_ID,
                action: ibapi::orders::Action::Buy,
                order_type: Some(ibapi::orders::OrderType::StopLimit),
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
        Err(ibapi::Error::Notice(ibapi::notices::Notice {
            request_id: Some(IB_ID),
            code,
            message: message.to_owned(),
            error_time: None,
            advanced_order_reject_json: None,
        }))
    }

    /// The answer `events` give the amend, read in order, or the reader's when they run out.
    fn answer(patch: AmendPatch, events: Vec<Result<PlaceOrder, ibapi::Error>>) -> AmendAnswer {
        let held = held();
        let amended = patch.apply(&target(&held), Decimal::ZERO).unwrap();
        let mut reader = AmendReader::new(IB_ID, &held, &patch, &amended, None);
        for event in events {
            if let Some(answer) = reader.read(event) {
                return answer;
            }
        }
        reader.finish()
    }

    /// [`sent`], stated in `status`.
    fn sent_as(
        status: OrderStatusKind,
        price: f64,
        quantity: f64,
        trigger: f64,
    ) -> Result<PlaceOrder, ibapi::Error> {
        match sent(price, quantity, trigger) {
            Ok(PlaceOrder::OpenOrder(data)) => Ok(PlaceOrder::OpenOrder(OrderData {
                order_state: ibapi::orders::OrderState {
                    status,
                    ..ibapi::orders::OrderState::default()
                },
                ..data
            })),
            _ => unreachable!(),
        }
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
            Ok(PlaceOrder::OpenOrder(mut data)) => {
                data.order.order_id = IB_ID + 1;
                Ok(PlaceOrder::OpenOrder(data))
            }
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
        // A client that has closed for good: not transient, as for a send failing so.
        for closed in [ibapi::Error::Shutdown, ibapi::Error::ConnectionFailed] {
            assert!(matches!(
                answer(patch, vec![Err(closed)]),
                AmendAnswer::Unknown(ConnectivityError::Closed(_))
            ));
        }
        assert!(matches!(
            answer(patch, vec![status(OrderStatusKind::Submitted)]),
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));
    }

    /// A modify of an order working at the exchange, as IB answered one on paper: its values
    /// echoed `PreSubmitted`, then `Submitted`, which makes it at once, before anything after.
    #[test]
    fn a_submitted_echo_makes_it_at_once() {
        let patch = AmendPatch::default().with_price(dec!(101));
        let events = vec![
            sent_as(OrderStatusKind::PreSubmitted, 101.0, 10.0, 99.0),
            status(OrderStatusKind::PreSubmitted),
            sent_as(OrderStatusKind::Submitted, 101.0, 10.0, 99.0),
            notice(201, "Order rejected - reason:after the answer"),
        ];
        assert!(matches!(
            answer(patch, events),
            AmendAnswer::Made(stated) if stated.price == Some(dec!(101))
        ));
    }

    /// An order IB holds never becomes `Submitted`: its echo makes the amend once nothing more
    /// comes, as the latest echo states it.
    #[test]
    fn an_echo_followed_by_nothing_else_makes_it() {
        let patch = AmendPatch::default().with_price(dec!(101));
        let held_echo = || sent_as(OrderStatusKind::PreSubmitted, 101.0, 10.0, 99.0);
        let mut reader_answer = answer(patch, vec![held_echo()]);
        assert!(
            matches!(reader_answer, AmendAnswer::Made(ref stated) if stated.price == Some(dec!(101)))
        );
        reader_answer = answer(
            patch,
            vec![
                held_echo(),
                status(OrderStatusKind::PreSubmitted),
                sent_as(OrderStatusKind::PreSubmitted, 101.0, 11.0, 99.0),
            ],
        );
        assert!(
            matches!(reader_answer, AmendAnswer::Made(ref stated) if stated.quantity == dec!(11))
        );
    }

    /// A modify IB's price check refused, as IB answered it on paper: echoed `PreSubmitted`, IB
    /// cancelling the order, the new values echoed `Submitted`, then the refusal. The order ended
    /// with it.
    #[test]
    fn a_refusal_after_ib_began_cancelling_the_order_ends_it() {
        let patch = AmendPatch::default().with_price(dec!(2500));
        let refused = || {
            vec![
                sent_as(OrderStatusKind::PreSubmitted, 2500.0, 10.0, 99.0),
                status(OrderStatusKind::PreSubmitted),
                sent_as(OrderStatusKind::PendingCancel, 2500.0, 10.0, 99.0),
                status(OrderStatusKind::PendingCancel),
                sent_as(OrderStatusKind::Submitted, 2500.0, 10.0, 99.0),
                status(OrderStatusKind::Submitted),
            ]
        };
        let mut events = refused();
        events.push(notice(
            201,
            "Order rejected - reason:Order has been cancelled already, too late to replace",
        ));
        match answer(patch, events) {
            AmendAnswer::Refused(OrderError::AmendEndedOrder(AmendRefusal::Venue(reason))) => {
                assert!(reason.contains("too late to replace"), "{reason}");
            }
            other => panic!("expected AmendEndedOrder, got {other:?}"),
        }

        // The order's end answers as well, and so does 104, which IB sends for an ended order.
        let mut events = refused();
        events.push(status(OrderStatusKind::Cancelled));
        assert!(matches!(
            answer(patch, events),
            AmendAnswer::Refused(OrderError::AmendEndedOrder(AmendRefusal::Venue(_)))
        ));
        let mut events = refused();
        events.push(notice(104, "Can't modify a filled order."));
        assert!(matches!(
            answer(patch, events),
            AmendAnswer::Refused(OrderError::AmendEndedOrder(AmendRefusal::Venue(_)))
        ));
    }

    /// IB cancelling the order, told by its status alone or by an order IB sent in either
    /// cancelling status, keeps an echo from answering: with nothing after it, the outcome is
    /// unknown.
    #[test]
    fn ib_cancelling_the_order_leaves_an_echo_unanswered() {
        let patch = AmendPatch::default().with_price(dec!(101));
        let echo = || sent_as(OrderStatusKind::PreSubmitted, 101.0, 10.0, 99.0);
        for kind in [
            OrderStatusKind::PendingCancel,
            OrderStatusKind::ApiCancelled,
        ] {
            for cancelling in [
                status(kind.clone()),
                sent_as(kind.clone(), 100.0, 10.0, 99.0),
            ] {
                assert!(matches!(
                    answer(patch, vec![echo(), cancelling]),
                    AmendAnswer::Unknown(ConnectivityError::Timeout)
                ));
            }
        }
        // An error that does not say the order ended leaves it unknown: a cancel can fail.
        assert!(matches!(
            answer(
                patch,
                vec![
                    status(OrderStatusKind::PendingCancel),
                    notice(
                        10148,
                        "OrderId 7 that needs to be cancelled cannot be cancelled"
                    ),
                ]
            ),
            AmendAnswer::Unknown(ConnectivityError::Socket(_))
        ));
        // A hold notice still leaves it unknown.
        assert!(matches!(
            answer(
                patch,
                vec![
                    status(OrderStatusKind::PendingCancel),
                    notice(INFORMATIONAL_ORDER_CODES[0], "held"),
                ]
            ),
            AmendAnswer::Unknown(ConnectivityError::Socket(_))
        ));
    }

    /// What a read of the subscription yields.
    type Read = Option<Result<SubscriptionItem<PlaceOrder>, ibapi::Error>>;

    /// The answer to the amend of [`held`] to a price of 101, read from `next` on a fake clock
    /// that only `next` moves, by moving the `Cell` it is given; and the clock's time from the
    /// start when it answered.
    fn read_price_amend(
        timeout: Duration,
        settle: Duration,
        mut next: impl FnMut(&std::cell::Cell<Duration>, Duration) -> Read,
    ) -> (AmendAnswer, Duration) {
        let held = held();
        let patch = AmendPatch::default().with_price(dec!(101));
        let amended = patch.apply(&target(&held), Decimal::ZERO).unwrap();
        let start = Instant::now();
        let elapsed = std::cell::Cell::new(Duration::ZERO);
        let answer = read_amend_answer(
            AmendReader::new(IB_ID, &held, &patch, &amended, None),
            timeout,
            settle,
            || start + elapsed.get(),
            |left| next(&elapsed, left),
        );
        (answer, elapsed.get())
    }

    fn data(event: Result<PlaceOrder, ibapi::Error>) -> Read {
        Some(event.map(SubscriptionItem::Data))
    }

    fn echo() -> Read {
        data(sent_as(OrderStatusKind::PreSubmitted, 101.0, 10.0, 99.0))
    }

    /// A read that waits all it may and times out.
    fn wait_out(clock: &std::cell::Cell<Duration>, left: Duration) -> Read {
        clock.set(clock.get() + left);
        None
    }

    /// Frames of the answer lost to a gap leave whether IB made the amend unknown, even after an
    /// echo of its values that the amend would otherwise settle on.
    #[test]
    fn a_gap_in_the_answer_leaves_it_unknown() {
        let mut reads = vec![
            echo(),
            Some(Ok(SubscriptionItem::Gap(
                ibapi::subscriptions::Gap::Reconnected,
            ))),
        ]
        .into_iter();
        let (answer, _) =
            read_price_amend(Duration::from_secs(10), Duration::from_secs(1), |_, _| {
                reads.next().flatten()
            });
        assert!(matches!(
            answer,
            AmendAnswer::Unknown(ConnectivityError::Socket(reason)) if reason.contains("lost frames")
        ));
    }

    /// Each read is given the time left, never more than the timeout; with nothing answering,
    /// the answer is unknown at the deadline.
    #[test]
    fn the_reads_are_bounded_by_the_timeout() {
        let mut lefts = Vec::new();
        let (answer, at) = read_price_amend(
            Duration::from_millis(40),
            Duration::from_secs(1),
            |clock, left| {
                lefts.push(left);
                clock.set(clock.get() + Duration::from_millis(5));
                data(status(OrderStatusKind::Submitted))
            },
        );
        assert!(matches!(
            answer,
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));
        assert_eq!(at, Duration::from_millis(40));
        assert_eq!(lefts.len(), 8);
        assert_eq!(lefts[0], Duration::from_millis(40));
        assert!(lefts.windows(2).all(|pair| pair[1] < pair[0]), "{lefts:?}");
    }

    /// After an echo that does not answer at once, the reads are bounded by the settle time, a
    /// later echo does not extend it, and notices count toward it: the echo answers when it
    /// passes, as the latest echo states it.
    #[test]
    fn an_echo_settles_within_the_settle_time() {
        let mut reads = 0;
        let mut lefts = Vec::new();
        let (answer, at) = read_price_amend(
            Duration::from_secs(10),
            Duration::from_millis(30),
            |clock, left| {
                reads += 1;
                match reads {
                    1 => echo(),
                    3 => data(sent_as(OrderStatusKind::PreSubmitted, 101.0, 11.0, 99.0)),
                    _ => {
                        lefts.push(left);
                        clock.set(clock.get() + Duration::from_millis(5));
                        Some(Ok(SubscriptionItem::Notice(ibapi::notices::Notice {
                            request_id: Some(IB_ID),
                            code: 399,
                            message: "Warning: held".to_owned(),
                            error_time: None,
                            advanced_order_reject_json: None,
                        })))
                    }
                }
            },
        );
        assert!(matches!(answer, AmendAnswer::Made(stated) if stated.quantity == dec!(11)));
        assert_eq!(at, Duration::from_millis(30));
        assert_eq!(lefts[0], Duration::from_millis(30));
        assert!(
            lefts.iter().all(|left| *left <= Duration::from_millis(30)),
            "{lefts:?}"
        );
    }

    /// IB beginning to cancel the order just inside the settle time keeps the echo from
    /// answering; with nothing before the settle time passes, the echo answers then.
    #[test]
    fn the_settle_time_is_the_veto_window() {
        let settle = Duration::from_millis(30);
        let mut reads = 0;
        let (answer, at) = read_price_amend(Duration::from_millis(100), settle, |clock, left| {
            reads += 1;
            match reads {
                1 => echo(),
                2 => {
                    clock.set(clock.get() + left - Duration::from_millis(1));
                    data(status(OrderStatusKind::PendingCancel))
                }
                _ => wait_out(clock, left),
            }
        });
        assert!(matches!(
            answer,
            AmendAnswer::Unknown(ConnectivityError::Timeout)
        ));
        assert_eq!(at, Duration::from_millis(100), "read on to the timeout");

        let mut reads = 0;
        let (answer, at) = read_price_amend(Duration::from_millis(100), settle, |clock, left| {
            reads += 1;
            if reads == 1 {
                echo()
            } else {
                wait_out(clock, left)
            }
        });
        assert!(matches!(answer, AmendAnswer::Made(_)));
        assert_eq!(at, settle);
    }

    /// The 10 s bound cuts the settle time short for an echo near it.
    #[test]
    fn the_timeout_cuts_the_settle_time_short() {
        let mut reads = 0;
        let (answer, at) = read_price_amend(
            Duration::from_millis(40),
            Duration::from_millis(30),
            |clock, left| {
                reads += 1;
                if reads == 1 {
                    clock.set(Duration::from_millis(25));
                    echo()
                } else {
                    wait_out(clock, left)
                }
            },
        );
        assert!(matches!(answer, AmendAnswer::Made(_)));
        assert_eq!(at, Duration::from_millis(40));
    }

    /// The subscription ending before the bound leaves the amend's outcome unknown, an echo
    /// read before it or not; a read that waited all it may is no end.
    #[test]
    fn the_subscription_ending_leaves_it_unknown() {
        let mut reads = 0;
        let (answer, _) =
            read_price_amend(Duration::from_secs(10), Duration::from_secs(1), |_, _| {
                reads += 1;
                if reads == 1 { echo() } else { None }
            });
        assert!(matches!(
            answer,
            AmendAnswer::Unknown(ConnectivityError::Socket(_))
        ));
        let (answer, _) =
            read_price_amend(Duration::from_secs(10), Duration::from_secs(1), |_, _| None);
        assert!(matches!(
            answer,
            AmendAnswer::Unknown(ConnectivityError::Socket(_))
        ));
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
