//! Reading the order-update subscription for the account stream: its frames, the notices IB sends
//! with them, and the reason IB gives for an order it ended.
//!
//! IB says why it cancelled an order only in the error 202 it sends after the order's `Cancelled`
//! status: "Order Canceled - reason:" and the cause as free text. `ibapi` forwards that error to
//! the order-update subscription as a [`Notice`]. The account stream's reader holds each
//! `Cancelled` until the next frame, which in every case seen on paper is that 202, in the same
//! millisecond, and reads the reason from it ([`reason_of_202`]).

use std::time::Duration;

use ibapi::{
    Notice, ORDER_CANCELLED_CODE,
    orders::OrderUpdate,
    subscriptions::{SubscriptionItem, sync::Subscription},
};

use crate::order::state::EndReason;

/// How long the reader holds an order's `Cancelled` for the error 202 that follows it, when no
/// other frame comes first.
///
/// IB has sent the 202 in the same millisecond as the status in every case seen, so the hold
/// ends at once in practice; the bound only matters when the stream goes quiet after a
/// `Cancelled` with no 202, which has not been seen.
pub(super) const END_REASON_WAIT: Duration = Duration::from_millis(200);

/// One read of the order-update subscription.
// `Item` is as large as `ibapi`'s own answer to a read (an `OpenOrder` frame is ~3 KB), which it
// carries as is: boxing it would allocate on every frame to shrink a value that only moves once,
// from the read to the reader.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub(super) enum Read {
    /// A frame, a notice, or the error that ends the subscription.
    Item(Result<SubscriptionItem<OrderUpdate>, ibapi::Error>),
    /// The wait passed with nothing to read.
    TimedOut,
    /// The subscription ended without an error.
    Ended,
}

/// The order-update subscription as the account stream's reader reads it, so tests can script it.
pub(super) trait OrderUpdates {
    /// The next read: blocking until something comes when `wait` is `None`, else at most `wait`.
    fn read(&mut self, wait: Option<Duration>) -> Read;
}

impl OrderUpdates for &Subscription<OrderUpdate> {
    fn read(&mut self, wait: Option<Duration>) -> Read {
        match wait {
            None => self.next().map_or(Read::Ended, Read::Item),
            Some(wait) => timed_read(self.next_timeout(wait), || self.is_terminated()),
        }
    }
}

/// The read a timed wait on a subscription gave: its `answer`, or, when it gave none, the
/// subscription's end if `terminated` says it ended, else the wait passing.
fn timed_read(
    answer: Option<Result<SubscriptionItem<OrderUpdate>, ibapi::Error>>,
    terminated: impl FnOnce() -> bool,
) -> Read {
    match answer {
        Some(item) => Read::Item(item),
        None if terminated() => Read::Ended,
        None => Read::TimedOut,
    }
}

/// A scripted subscription for tests: each read takes the script's next [`Read`], whatever the
/// wait, and [`Read::Ended`] once it runs out.
#[cfg(test)]
pub(super) struct Reads<I>(pub(super) I);

#[cfg(test)]
impl<I: Iterator<Item = Read>> OrderUpdates for Reads<I> {
    fn read(&mut self, _wait: Option<Duration>) -> Read {
        self.0.next().unwrap_or(Read::Ended)
    }
}

/// The reason IB gives in `notice`, an error 202 "Order Canceled - reason:" for the order `ib_id`;
/// `None` for any other notice, and for a 202 with no reason, which IB sends for a cancel this
/// client asked for and for an immediate order's unfilled rest.
///
/// The text after "reason:" is IB's, for a person to read, so it becomes
/// [`EndReason::Other`], with any HTML tag (IB has sent a `<br>`) turned into a space and
/// whitespace collapsed.
pub(super) fn reason_of_202(notice: &Notice, ib_id: i32) -> Option<EndReason> {
    if !is_202_of(notice, ib_id) {
        return None;
    }
    let text = text_after_reason(&notice.message)?;
    let text = plain_text(text);
    (!text.is_empty()).then_some(EndReason::Other(text))
}

/// Whether `notice` is an error 202 for the order `ib_id`.
pub(super) fn is_202_of(notice: &Notice, ib_id: i32) -> bool {
    notice.code == ORDER_CANCELLED_CODE && notice.request_id == Some(ib_id)
}

/// The text after the first "reason:" in `message`, any case; `None` when there is none.
fn text_after_reason(message: &str) -> Option<&str> {
    const MARKER: &str = "reason:";
    let at = message.to_ascii_lowercase().find(MARKER)?;
    // `to_ascii_lowercase` keeps every byte offset, so `at` indexes `message` too.
    Some(&message[at + MARKER.len()..])
}

/// `text` with each HTML tag replaced by a space, and runs of whitespace by one space, trimmed.
fn plain_text(text: &str) -> String {
    let mut untagged = String::with_capacity(text.len());
    let mut in_tag = false;
    for c in text.chars() {
        match c {
            '<' => in_tag = true,
            '>' if in_tag => {
                in_tag = false;
                untagged.push(' ');
            }
            _ if !in_tag => untagged.push(c),
            _ => {}
        }
    }
    untagged.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notice(code: i32, request_id: Option<i32>, message: &str) -> Notice {
        Notice {
            request_id,
            code,
            message: message.to_string(),
            error_time: None,
            advanced_order_reject_json: String::new(),
        }
    }

    /// The text IB sent on paper (2026-12-14) when its price check cancelled a working order.
    const PRICE_CHECK: &str = "Order Canceled - reason:We cannot accept an order at a limit price \
        at or more aggressive than 360.246112. Please submit your order <br>using a limit price \
        that is closer to the current market price of 340.24.";

    #[test]
    fn a_202_with_a_reason_gives_its_text_without_tags() {
        assert_eq!(
            reason_of_202(&notice(202, Some(7), PRICE_CHECK), 7),
            Some(EndReason::Other(
                "We cannot accept an order at a limit price at or more aggressive than \
                 360.246112. Please submit your order using a limit price that is closer to the \
                 current market price of 340.24."
                    .to_string()
            ))
        );
    }

    #[test]
    fn a_202_with_no_reason_gives_none() {
        for message in [
            "Order Canceled - reason:",
            "Order Canceled - reason:  ",
            "Order Canceled - reason:<br>",
        ] {
            assert_eq!(
                reason_of_202(&notice(202, Some(7), message), 7),
                None,
                "{message}"
            );
        }
    }

    #[test]
    fn the_reason_marker_is_read_in_any_case() {
        assert_eq!(
            reason_of_202(&notice(202, Some(7), "Order cancelled - Reason: Margin"), 7),
            Some(EndReason::Other("Margin".to_string()))
        );
    }

    #[test]
    fn a_202_without_a_reason_marker_gives_none() {
        assert_eq!(
            reason_of_202(&notice(202, Some(7), "Order Canceled"), 7),
            None
        );
    }

    #[test]
    fn a_notice_of_another_code_or_order_gives_none() {
        assert_eq!(reason_of_202(&notice(201, Some(7), PRICE_CHECK), 7), None);
        assert_eq!(reason_of_202(&notice(202, Some(8), PRICE_CHECK), 7), None);
        assert_eq!(reason_of_202(&notice(202, None, PRICE_CHECK), 7), None);
    }

    #[test]
    fn a_timed_read_with_no_answer_is_the_end_only_once_the_subscription_ended() {
        assert!(matches!(timed_read(None, || true), Read::Ended));
        assert!(matches!(timed_read(None, || false), Read::TimedOut));
        assert!(matches!(
            timed_read(Some(Err(ibapi::Error::Shutdown)), || true),
            Read::Item(Err(ibapi::Error::Shutdown))
        ));
    }

    #[test]
    fn plain_text_keeps_a_lone_closing_bracket() {
        assert_eq!(plain_text("a > b <i>c</i>  d"), "a > b c d");
    }
}
