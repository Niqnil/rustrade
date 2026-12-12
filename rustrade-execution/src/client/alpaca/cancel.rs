//! Which orders this client has asked Alpaca to cancel, so that a `canceled` Alpaca reports for one
//! of them is reported with [`EndReason::Requested`](crate::order::state::EndReason::Requested).
//!
//! Alpaca says `canceled` both for a cancel the account asked for and for one it or an exchange
//! made itself (time in force, the cancel of a bracket's other legs), and names no cause. The
//! account stream and the lookups of an order that ended read the cause from [`CancelsRequested`]:
//! only a cancel this client asked for is known to it.

use lru::LruCache;
use smol_str::SmolStr;
use std::{num::NonZeroUsize, sync::Arc};

/// How many order ids [`CancelsRequested`] remembers, before it forgets the least recently used.
///
/// An order forgotten reads as cancelled without a reason, as a cancel asked for elsewhere does.
/// `cancel_order`'s rustdoc and the CHANGELOG quote this number.
const CANCELS_REQUESTED: NonZeroUsize = match NonZeroUsize::new(8_192) {
    Some(capacity) => capacity,
    None => panic!("a non-zero literal"),
};

/// The orders this client has asked Alpaca to cancel, by order id. Shared by every clone of the
/// client and every account stream, as an order cancelled through one is reported by any of them.
///
/// An order is recorded before its cancel request is sent ([`request`](Self::request)): the
/// stream's `canceled` can arrive before the request's answer. It stays recorded after the order's
/// end is seen, since a lookup may read the same order after the stream did, and is forgotten only
/// when the set is full, the least recently used first, past [`CANCELS_REQUESTED`] orders.
///
/// A cancel asked for by another session or Alpaca's web app is not known to this client. A
/// record forgotten while its request is in flight, after the bound of other requests, is kept
/// on a best-effort basis: it is recorded again when the request settles.
#[derive(Debug, Clone)]
pub(super) struct CancelsRequested(Arc<parking_lot::Mutex<LruCache<SmolStr, Request>>>);

/// What [`CancelsRequested`] holds of one order.
#[derive(Debug, Clone, Copy)]
struct Request {
    /// Cancel requests sent for the order and not yet answered, or dropped before they were.
    in_flight: u32,
    /// Whether a request was answered with success, or its outcome is unknown: Alpaca may have
    /// taken it. Without that, the record lasts only as long as a request is in flight.
    stands: bool,
}

impl Default for CancelsRequested {
    fn default() -> Self {
        Self(Arc::new(parking_lot::Mutex::new(LruCache::new(
            CANCELS_REQUESTED,
        ))))
    }
}

impl CancelsRequested {
    /// Record that a cancel of the order `id` is about to be sent, until the returned guard is
    /// dropped.
    ///
    /// The record stands once the guard is dropped, unless [`CancelRequest::refused`] was called
    /// on it first. A request whose future is dropped before its answer, so that Alpaca may have
    /// taken it, therefore stands. A refusal removes the record only if no other request for the
    /// order is in flight or stood before, so it cannot erase another request's.
    pub(super) fn request(&self, id: SmolStr) -> CancelRequest<'_> {
        let mut requests = self.0.lock();
        match requests.get_mut(id.as_str()) {
            Some(request) => request.in_flight = request.in_flight.saturating_add(1),
            None => {
                // A clone of an id longer than `SmolStr` holds inline shares its allocation.
                requests.put(
                    id.clone(),
                    Request {
                        in_flight: 1,
                        stands: false,
                    },
                );
            }
        }
        CancelRequest {
            set: self,
            id,
            stands: true,
        }
    }

    /// Whether this client has asked Alpaca to cancel the order `id`, marking it recently used if
    /// so.
    pub(super) fn contains(&self, id: &str) -> bool {
        self.0.lock().get(id).is_some()
    }
}

/// A cancel request being sent, recorded in [`CancelsRequested`] until this is dropped. Made by
/// [`CancelsRequested::request`].
#[derive(Debug)]
#[must_use = "the request is settled when this is dropped"]
pub(super) struct CancelRequest<'a> {
    set: &'a CancelsRequested,
    id: SmolStr,
    stands: bool,
}

impl CancelRequest<'_> {
    /// Alpaca refused the request in a way that shows it did not cancel the order, so the record
    /// need not stand on this request's account.
    pub(super) fn refused(mut self) {
        self.stands = false;
    }
}

impl Drop for CancelRequest<'_> {
    fn drop(&mut self) {
        let mut requests = self.set.0.lock();
        let Some(request) = requests.get_mut(self.id.as_str()) else {
            // Forgotten while in flight, by more than the bound of other requests: record the
            // request again if it stands.
            if self.stands {
                requests.put(
                    self.id.clone(),
                    Request {
                        in_flight: 0,
                        stands: true,
                    },
                );
            }
            return;
        };
        request.in_flight = request.in_flight.saturating_sub(1);
        request.stands |= self.stands;
        if request.in_flight == 0 && !request.stands {
            requests.pop(self.id.as_str());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(set: &CancelsRequested, from: usize, count: usize) {
        for n in from..from + count {
            drop(set.request(format!("filler-{n}").into()));
        }
    }

    #[test]
    fn a_request_is_recorded_while_in_flight_and_after_it_succeeds() {
        let set = CancelsRequested::default();
        assert!(!set.contains("a"));
        let request = set.request("a".into());
        assert!(set.contains("a"), "recorded before the answer");
        drop(request);
        assert!(set.contains("a"), "recorded once answered");
    }

    #[test]
    fn a_request_that_is_dropped_before_its_answer_stands() {
        let set = CancelsRequested::default();
        drop(set.request("a".into()));
        assert!(set.contains("a"), "Alpaca may have taken it");
    }

    #[test]
    fn a_refused_request_is_recorded_while_in_flight_and_removed_after() {
        let set = CancelsRequested::default();
        let request = set.request("a".into());
        assert!(set.contains("a"));
        request.refused();
        assert!(!set.contains("a"));
    }

    #[test]
    fn a_refusal_leaves_the_record_of_an_earlier_request() {
        let set = CancelsRequested::default();
        drop(set.request("a".into()));
        set.request("a".into()).refused();
        assert!(set.contains("a"));
    }

    #[test]
    fn a_refusal_leaves_the_record_of_a_request_in_flight() {
        let set = CancelsRequested::default();
        let first = set.request("a".into());
        set.request("a".into()).refused();
        assert!(set.contains("a"), "the first is still in flight");
        // The first one is answered with success, or its outcome is unknown.
        drop(first);
        assert!(set.contains("a"));
        // The first one is refused too, with nothing else standing.
        let set = CancelsRequested::default();
        let first = set.request("a".into());
        let second = set.request("a".into());
        first.refused();
        assert!(set.contains("a"), "the second is still in flight");
        second.refused();
        assert!(!set.contains("a"));
    }

    #[test]
    fn a_clone_shares_the_set() {
        let set = CancelsRequested::default();
        let clone = set.clone();
        drop(set.request("a".into()));
        assert!(clone.contains("a"));
    }

    #[test]
    fn the_least_recently_used_order_is_forgotten_past_the_bound() {
        let set = CancelsRequested::default();
        drop(set.request("first".into()));
        drop(set.request("kept".into()));
        fill(&set, 0, CANCELS_REQUESTED.get() - 2);
        // The set is full. Reading `kept` marks it recently used, so the next request forgets
        // `first`, the least recently used.
        assert!(set.contains("kept"));
        fill(&set, CANCELS_REQUESTED.get(), 1);
        assert!(!set.contains("first"), "forgotten past the bound");
        assert!(set.contains("kept"), "recently used");
        assert!(set.contains("filler-0"), "later than the one forgotten");
    }

    #[test]
    fn a_request_forgotten_in_flight_is_recorded_again_if_it_stands() {
        let set = CancelsRequested::default();
        let request = set.request("a".into());
        fill(&set, 0, CANCELS_REQUESTED.get());
        assert!(!set.contains("a"), "forgotten in flight");
        drop(request);
        assert!(set.contains("a"));

        let request = set.request("b".into());
        fill(&set, CANCELS_REQUESTED.get(), CANCELS_REQUESTED.get());
        request.refused();
        assert!(!set.contains("b"));
    }
}
