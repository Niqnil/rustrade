//! Reading the order-update subscription for the account stream: its frames, the notices IB sends
//! with them, and the reason IB gives for an order it ended.
//!
//! IB says why it cancelled an order only in the error 202 it sends after the order's `Cancelled`
//! status: "Order Canceled - reason:" and the cause as free text. `ibapi` forwards that error to
//! the order-update subscription as a [`Notice`]. The account stream's reader holds each
//! `Cancelled` until the next frame, which in every case seen on paper is that 202, in the same
//! millisecond, and reads the reason from it ([`answer_202`]).

use std::time::Duration;

use ibapi::{
    client::blocking::Subscription,
    notices::{Notice, ORDER_CANCELLED_CODE},
    orders::OrderUpdate,
    subscriptions::SubscriptionItem,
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
///
/// A subscription whose channel closed answers a timed wait with nothing and does not count
/// itself ended (`ibapi` 5.8.0), so that read is the wait passing; the reader's next read, which
/// waits for nothing, finds the end.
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

/// What a notice says about why IB ended the order `ib_id`.
#[derive(Debug, PartialEq)]
pub(super) enum Answer202 {
    /// The notice is not an error 202 for this order.
    NotThisOrder,
    /// An error 202 "Order Canceled - reason:" for this order with no reason, which IB sends for
    /// a cancel this client asked for and for an immediate order's unfilled rest.
    NoReason,
    /// An error 202 for this order with IB's reason: the text after "reason:", which is IB's,
    /// for a person to read, as [`EndReason::Other`]. Any HTML tag in it (IB has sent a `<br>`)
    /// is turned into a space and whitespace is collapsed; an HTML entity is left as sent.
    Reason(EndReason),
}

/// What `notice` says about why IB ended the order `ib_id`.
pub(super) fn answer_202(notice: &Notice, ib_id: i32) -> Answer202 {
    if notice.code != ORDER_CANCELLED_CODE || notice.request_id != Some(ib_id) {
        return Answer202::NotThisOrder;
    }
    match text_after_reason(&notice.message).map(plain_text) {
        Some(text) if !text.is_empty() => Answer202::Reason(EndReason::Other(text)),
        _ => Answer202::NoReason,
    }
}

/// The text after the first "reason:" in `message`, any case; `None` when there is none.
fn text_after_reason(message: &str) -> Option<&str> {
    const MARKER: &[u8] = b"reason:";
    let at = message
        .as_bytes()
        .windows(MARKER.len())
        .position(|window| window.eq_ignore_ascii_case(MARKER))?;
    // The marker is ASCII, so the byte after it starts a character.
    Some(&message[at + MARKER.len()..])
}

/// `text` with each HTML tag replaced by a space, and runs of whitespace by one space, trimmed.
///
/// A `<` starts a tag only when a letter, `/` or `!` follows it and a `>` closes it, so a `<` in
/// the text itself ("a price < 5") is kept. The tag runs to the first `>` after it, however far,
/// so text like `"a <b and c > d"` loses `"<b and c >"` as a tag (`"a d"`); IB's reasons hold only
/// short tags such as `<br>`.
fn plain_text(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    // Whether whitespace or a tag came since the last character kept.
    let mut gap = false;
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        if c == '<'
            && let Some(len) = tag_len(rest)
        {
            rest = &rest[len..];
            gap = true;
            continue;
        }
        rest = &rest[c.len_utf8()..];
        if c.is_whitespace() {
            gap = true;
            continue;
        }
        if gap && !plain.is_empty() {
            plain.push(' ');
        }
        gap = false;
        plain.push(c);
    }
    plain
}

/// The length of the HTML tag `text` starts with, through its `>`; `None` when it starts none.
fn tag_len(text: &str) -> Option<usize> {
    let after = *text.as_bytes().get(1)?;
    if !(after.is_ascii_alphabetic() || matches!(after, b'/' | b'!')) {
        return None;
    }
    text.find('>').map(|end| end + 1)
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
            advanced_order_reject_json: None,
        }
    }

    /// The text IB sent on paper (2026-12-14) when its price check cancelled a working order.
    const PRICE_CHECK: &str = "Order Canceled - reason:We cannot accept an order at a limit price \
        at or more aggressive than 360.246112. Please submit your order <br>using a limit price \
        that is closer to the current market price of 340.24.";

    #[test]
    fn a_202_with_a_reason_gives_its_text_without_tags() {
        assert_eq!(
            answer_202(&notice(202, Some(7), PRICE_CHECK), 7),
            Answer202::Reason(EndReason::Other(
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
                answer_202(&notice(202, Some(7), message), 7),
                Answer202::NoReason,
                "{message}"
            );
        }
    }

    #[test]
    fn the_reason_marker_is_read_in_any_case() {
        assert_eq!(
            answer_202(&notice(202, Some(7), "Order cancelled - Reason: Margin"), 7),
            Answer202::Reason(EndReason::Other("Margin".to_string()))
        );
    }

    #[test]
    fn a_202_without_a_reason_marker_gives_none() {
        assert_eq!(
            answer_202(&notice(202, Some(7), "Order Canceled"), 7),
            Answer202::NoReason
        );
    }

    #[test]
    fn a_notice_of_another_code_or_order_gives_none() {
        for other in [
            notice(201, Some(7), PRICE_CHECK),
            notice(202, Some(8), PRICE_CHECK),
            notice(202, None, PRICE_CHECK),
        ] {
            assert_eq!(answer_202(&other, 7), Answer202::NotThisOrder, "{other:?}");
        }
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
    fn plain_text_keeps_a_less_than_sign_that_starts_no_tag() {
        assert_eq!(plain_text("a price < 5, use more"), "a price < 5, use more");
        assert_eq!(plain_text("<5"), "<5");
        assert_eq!(plain_text("a <= b"), "a <= b");
    }

    #[test]
    fn plain_text_keeps_an_unclosed_tag_as_text() {
        assert_eq!(plain_text("price <br then more"), "price <br then more");
    }

    #[test]
    fn plain_text_turns_tags_into_spaces_and_leaves_entities() {
        assert_eq!(plain_text("<b>a</b><br/>b<!-- x -->c"), "a b c");
        assert_eq!(plain_text("a&amp;b &lt; c"), "a&amp;b &lt; c");
        assert_eq!(plain_text("  \t a \n\n b  "), "a b");
        assert_eq!(plain_text("<br>"), "");
    }

    #[test]
    fn plain_text_takes_a_tag_to_the_first_closing_bracket() {
        assert_eq!(plain_text("a <b and c > d"), "a d");
    }

    #[test]
    fn plain_text_keeps_a_lone_closing_bracket() {
        assert_eq!(plain_text("a > b <i>c</i>  d"), "a > b c d");
    }
}
