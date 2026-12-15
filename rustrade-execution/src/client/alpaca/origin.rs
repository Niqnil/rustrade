//! Which of the account's orders Alpaca placed itself, so that their fills are reported as
//! [`TradeOrigin::Liquidation`].
//!
//! Alpaca marks an order it places itself with `origin: "broker"` and a `broker_reason`. Seen for
//! the sale of an in-the-money option Alpaca closed on its expiry day, with the reason
//! `options_expiration`. Neither field is in Alpaca's documentation, so both are read as optional
//! strings: any `origin` but `broker`, or none, reads as an ordinary order, and the reason is only
//! logged. The REST order endpoints carry them, and the `trade_updates` stream does not.
//!
//! So the account stream reads an order over REST before it reports the order's first fill,
//! unless this client placed the order ([`PlacedOrders`]). [`OriginTracker`] holds the fill, and
//! the order's later events, until the read answers.

use crate::{
    AccountEventKind, UnindexedAccountEvent,
    trade::{TradeAmendmentKind, TradeOrigin},
};
use fnv::FnvHashSet;
use lru::LruCache;
use smol_str::SmolStr;
use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::time::Instant;
use tracing::{info, warn};

use super::replace::ReplaceFacts;

/// The origin an Alpaca order's `origin` field gives its fills: [`TradeOrigin::Liquidation`] for
/// `broker`, an order Alpaca placed itself, and [`TradeOrigin::Order`] for any other value or
/// none.
pub(super) fn origin_of(origin: Option<&str>) -> TradeOrigin {
    match origin {
        Some("broker") => TradeOrigin::Liquidation,
        _ => TradeOrigin::Order,
    }
}

/// Log that `order_id` is an order Alpaca placed itself, naming its `broker_reason`, when
/// `origin` says so. Called once per read of the order, and once per orders listing that lists it.
pub(super) fn log_broker_order(order_id: &str, origin: TradeOrigin, broker_reason: Option<&str>) {
    if origin == TradeOrigin::Liquidation {
        info!(
            order_id,
            broker_reason = broker_reason.unwrap_or("none given"),
            "Alpaca placed this order itself - its fills are reported as Liquidation"
        );
    }
}

/// How long the account stream holds a fill of an order it is reading the origin of, before it
/// reports the fill as an ordinary order, with a warning.
///
/// A read takes one REST round trip. The bound is the replace hold's, for the same reason: past
/// it, a read that failed or stalls would hold the fill longer than the information is worth.
pub(super) const ORIGIN_HOLD: Duration = super::replace::REPLACED_HOLD;

/// How many order ids, and separately how many client order ids, [`PlacedOrders`] remembers,
/// before it forgets the least recently used.
///
/// An order forgotten costs one REST read, at its next first fill on a stream, and nothing else.
const PLACED_ORDERS: NonZeroUsize = match NonZeroUsize::new(8_192) {
    Some(capacity) => capacity,
    None => panic!("a non-zero literal"),
};

/// How many origins [`OriginTracker`] remembers from its reads, before it forgets the least
/// recently used. A forgotten one is read again at the order's next fill.
const ORIGINS_READ: NonZeroUsize = match NonZeroUsize::new(1_024) {
    Some(capacity) => capacity,
    None => panic!("a non-zero literal"),
};

/// How many orders [`OriginTracker`] holds updates for at once. Past it, a fill that would wait
/// for a read is reported as an ordinary order at once, with a warning, so a burst of other
/// clients' fills cannot grow the held updates without bound.
const HELD_ORDERS: usize = 64;

/// The orders this client placed, and those a read of the account's open orders listed as not
/// Alpaca's own: orders whose fills the account stream does not read the origin of. Shared by
/// every clone of the client and every account stream, as an order placed through one fills on
/// any of them.
///
/// An order is known by its order id, and also by the client order id this client sent with it,
/// which is recorded before the order is sent: a fill can reach the stream before the placing
/// request's answer gives the order id. Each kind is bounded at [`PLACED_ORDERS`].
#[derive(Debug, Clone)]
pub(super) struct PlacedOrders(Arc<parking_lot::Mutex<Placed>>);

/// What [`PlacedOrders`] holds.
#[derive(Debug)]
struct Placed {
    /// Order ids.
    ids: LruCache<SmolStr, ()>,
    /// Client order ids this client sent with an order.
    cids: LruCache<SmolStr, ()>,
}

impl Default for PlacedOrders {
    fn default() -> Self {
        Self(Arc::new(parking_lot::Mutex::new(Placed {
            ids: LruCache::new(PLACED_ORDERS),
            cids: LruCache::new(PLACED_ORDERS),
        })))
    }
}

impl PlacedOrders {
    /// Remember `ids`, each an order id this client placed or saw listed open.
    pub(super) fn insert<'a>(&self, ids: impl IntoIterator<Item = &'a str>) {
        // Built before locking, so the lock is not held across the allocations.
        let ids: Vec<SmolStr> = ids.into_iter().map(SmolStr::new).collect();
        let mut placed = self.0.lock();
        for id in ids {
            placed.ids.put(id, ());
        }
    }

    /// Remember `cid`, the client order id of an order this client is about to send.
    pub(super) fn insert_cid(&self, cid: &str) {
        let cid = SmolStr::new(cid);
        self.0.lock().cids.put(cid, ());
    }

    /// Whether the order id `id` is remembered, marking it recently used if so.
    pub(super) fn contains(&self, id: &str) -> bool {
        self.0.lock().ids.get(id).is_some()
    }

    /// Whether the order `id`, sent with the client order id `cid` if it has one, is remembered
    /// by either, marking it recently used if so.
    pub(super) fn contains_order(&self, id: &str, cid: Option<&str>) -> bool {
        let mut placed = self.0.lock();
        placed.ids.get(id).is_some() || cid.is_some_and(|cid| placed.cids.get(cid).is_some())
    }

    /// Learn from `facts` of a replace that the replacement of an order this client placed is
    /// the client's too, whichever of the replace's events names the pair.
    pub(super) fn learn_replace(&self, facts: &ReplaceFacts) {
        let mut placed = self.0.lock();
        if let Some(replaces) = &facts.replaces
            && placed.ids.get(replaces.as_str()).is_some()
        {
            placed.ids.put(facts.id.clone(), ());
        }
        if let Some(replaced_by) = &facts.replaced_by
            && placed.ids.get(facts.id.as_str()).is_some()
        {
            placed.ids.put(replaced_by.clone(), ());
        }
    }
}

/// One `trade_updates` event, converted: what [`ReplaceTracker`](super::replace::ReplaceTracker)
/// takes next.
#[derive(Debug)]
pub(super) struct Update {
    /// What the event says about a replace, if it is an event of one.
    pub(super) facts: Option<ReplaceFacts>,
    /// The events it converted to.
    pub(super) events: Vec<UnindexedAccountEvent>,
}

/// What [`OriginTracker::route`] decides for an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Route {
    /// Report it now, with this origin on its trades.
    Pass(TradeOrigin),
    /// Give it to [`OriginTracker::hold`]: it waits for its order's read.
    Hold,
}

/// The updates of one order, held for the read of its origin.
#[derive(Debug)]
struct Held {
    /// The order id.
    id: SmolStr,
    /// Its updates, in the order they arrived.
    updates: Vec<Update>,
    /// When they are reported anyway.
    deadline: Instant,
}

/// What one Alpaca account stream knows of its orders' origins, so that it reports the fills of
/// an order Alpaca placed itself as [`TradeOrigin::Liquidation`] (see the module docs). Owned by
/// the stream's task, and told the time by its caller.
///
/// - **Which fills wait.** A fill, or a correction of one, of an order that is neither in
///   [`PlacedOrders`] nor already read, waits for its order to be read: its owner takes the order
///   ids to read ([`take_reads`](Self::take_reads)) and hands each answer back
///   ([`process_read`](Self::process_read)). An order is read once at a time: a fill held while
///   an earlier read of its order is still in flight waits for that read. A fill of an order this
///   client placed is reported at once, as is every other event of an order not waiting.
/// - **Order kept.** While an order waits, each of its later events waits behind it, so its events
///   are reported in the order they arrived. Other orders' events are not held back.
///   The hold orders the stream's own events only: the reconnect's check of the orders that ended
///   while disconnected runs beside the stream, so it can report an order ended before a fill of
///   it held here. Nor does it order a replace across the hold: the replacement of an order held
///   here passes, so the replace tracker can see it before the held order's `pending_replace`,
///   and reports it then without the link to the order it replaced.
/// - **A read that fails,** finds no order, or does not answer within [`ORIGIN_HOLD`], lets the
///   order's events go with their trades as [`TradeOrigin::Order`], with a warning: the fills are
///   reported, without the origin, and are not corrected later. An answer after the hold still
///   serves the order's later fills. A not-found answer is remembered as `Order`; after a read
///   that failed, the order's next fill reads it again.
/// - **A disconnect** lets every held event go the same way ([`flush`](Self::flush)). They cannot
///   be dropped as the replace hold drops the ends it holds: the stream has already recorded these
///   fills as delivered, so the reconnect's fill recovery would not deliver them again.
#[derive(Debug)]
pub(super) struct OriginTracker {
    /// The orders whose fills need no read.
    placed: PlacedOrders,
    /// The origins read, by order id.
    read: LruCache<SmolStr, TradeOrigin>,
    /// The orders whose updates are held, oldest first. Each is held for the same time, so the
    /// front is due first.
    held: VecDeque<Held>,
    /// Order ids to read, not yet taken.
    reads: Vec<SmolStr>,
    /// Order ids asked for and not yet answered, taken or not.
    in_flight: FnvHashSet<SmolStr>,
    /// Whether [`HELD_ORDERS`] was reached and warned of, since a hold last started.
    saturated: bool,
}

impl OriginTracker {
    /// A tracker that reads the origin of any order not in `placed`.
    pub(super) fn new(placed: PlacedOrders) -> Self {
        Self {
            placed,
            read: LruCache::new(ORIGINS_READ),
            held: VecDeque::new(),
            reads: Vec::new(),
            in_flight: FnvHashSet::default(),
            saturated: false,
        }
    }

    /// The origin of the order `id` if it needs no read: [`TradeOrigin::Order`] for an order in
    /// [`PlacedOrders`], or the origin a read found. For the reconnect's fill recovery.
    pub(super) fn known_origin(&self, id: &str) -> Option<TradeOrigin> {
        self.read
            .peek(id)
            .copied()
            .or_else(|| self.placed.contains(id).then_some(TradeOrigin::Order))
    }

    /// Learn from `facts` of a replace whether the replacement is an order this client placed
    /// (see [`PlacedOrders::learn_replace`]).
    pub(super) fn learn_replace(&self, facts: &ReplaceFacts) {
        self.placed.learn_replace(facts);
    }

    /// What to do with an event of the order `id`, sent with the client order id `cid` if it has
    /// one: `fill` when it is a fill, or a correction of one. Decides without allocating, so an
    /// event that passes costs a lookup or two.
    pub(super) fn route(&mut self, id: &str, cid: Option<&str>, fill: bool) -> Route {
        if !self.held.is_empty() && self.held.iter().any(|held| held.id == id) {
            return Route::Hold;
        }
        // Only a trade carries an origin.
        if !fill {
            return Route::Pass(TradeOrigin::Order);
        }
        if let Some(origin) = self.read.get(id) {
            return Route::Pass(*origin);
        }
        if self.placed.contains_order(id, cid) {
            return Route::Pass(TradeOrigin::Order);
        }
        if self.held.len() >= HELD_ORDERS {
            if !self.saturated {
                self.saturated = true;
                warn!(
                    order_id = id,
                    held = self.held.len(),
                    "Alpaca WS: too many orders already wait for their origin - fills of orders this client did not place are reported as ordinary orders until one is released"
                );
            }
            return Route::Pass(TradeOrigin::Order);
        }
        Route::Hold
    }

    /// Hold `update` of the order `id`, which [`route`](Self::route) gave as [`Route::Hold`], at
    /// `now`. The first update held for an order asks for the order to be read.
    pub(super) fn hold(&mut self, id: SmolStr, update: Update, now: Instant) {
        if let Some(held) = self.held.iter_mut().find(|held| held.id == id) {
            held.updates.push(update);
            return;
        }
        self.saturated = false;
        if self.in_flight.insert(id.clone()) {
            self.reads.push(id.clone());
        }
        self.held.push_back(Held {
            id,
            updates: vec![update],
            deadline: now + ORIGIN_HOLD,
        });
    }

    /// The order ids to read since the last call.
    pub(super) fn take_reads(&mut self) -> Vec<SmolStr> {
        std::mem::take(&mut self.reads)
    }

    /// The updates to report now for `read`, the answer to the read of the order `id`, with the
    /// origin it found on their trades: its origin, `None` for Alpaca's not-found answer, or the
    /// failure.
    pub(super) fn process_read(
        &mut self,
        id: &SmolStr,
        read: Result<Option<TradeOrigin>, String>,
    ) -> Vec<Update> {
        self.in_flight.remove(id);
        let origin = match read {
            Ok(Some(origin)) => {
                self.read.put(id.clone(), origin);
                origin
            }
            Ok(None) => {
                warn!(
                    order_id = %id,
                    "Alpaca WS: Alpaca does not know the order of a fill - its fills are reported as an ordinary order"
                );
                self.read.put(id.clone(), TradeOrigin::Order);
                TradeOrigin::Order
            }
            Err(error) => {
                warn!(
                    order_id = %id,
                    %error,
                    "Alpaca WS: could not read the order of a fill - its fills are reported as an ordinary order"
                );
                TradeOrigin::Order
            }
        };
        let Some(position) = self.held.iter().position(|held| held.id == *id) else {
            // Released already, when its hold ran out: the answer serves its later fills.
            return Vec::new();
        };
        self.held
            .remove(position)
            .map(|held| with_origin(held.updates, origin))
            .unwrap_or_default()
    }

    /// When the earliest held order is due, if any is held.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.held.front().map(|held| held.deadline)
    }

    /// The updates of every order whose hold has run out by `now`, with their trades as
    /// [`TradeOrigin::Order`].
    pub(super) fn expire(&mut self, now: Instant) -> Vec<Update> {
        let mut due = Vec::new();
        while let Some(held) = self.held.front()
            && held.deadline <= now
        {
            let Some(held) = self.held.pop_front() else {
                break;
            };
            warn!(
                order_id = %held.id,
                hold_secs = ORIGIN_HOLD.as_secs(),
                "Alpaca WS: no answer yet to the read of a fill's order - its fills so far are reported as an ordinary order"
            );
            due.extend(held.updates);
        }
        due
    }

    /// Every held update, oldest order first, with its trades as [`TradeOrigin::Order`]: for a
    /// disconnect, which drops the reads in flight.
    pub(super) fn flush(&mut self) -> Vec<Update> {
        if !self.held.is_empty() {
            warn!(
                orders = self.held.len(),
                "Alpaca WS: disconnected while reading the origin of fills - they are reported as ordinary orders"
            );
        }
        self.reads.clear();
        self.in_flight.clear();
        self.saturated = false;
        self.held.drain(..).flat_map(|held| held.updates).collect()
    }
}

/// `updates` with `origin` on their trades.
fn with_origin(mut updates: Vec<Update>, origin: TradeOrigin) -> Vec<Update> {
    if origin != TradeOrigin::Order {
        for update in &mut updates {
            for event in &mut update.events {
                set_origin(event, origin);
            }
        }
    }
    updates
}

/// Put `origin` on the trade `event` carries, if it carries one: a fill, or the replacement of a
/// corrected fill.
pub(super) fn set_origin(event: &mut UnindexedAccountEvent, origin: TradeOrigin) {
    match &mut event.kind {
        AccountEventKind::Trade(trade) => trade.origin = origin,
        AccountEventKind::TradeAmended(amendment) => {
            if let TradeAmendmentKind::Corrected { replacement } = &mut amendment.kind {
                replacement.origin = origin;
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        order::id::{ClientOrderId, OrderId, StrategyId},
        trade::{AssetFees, Trade, TradeId},
    };
    use jiff::Timestamp;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use rustrade_instrument::{
        Side, asset::name::AssetNameExchange, exchange::ExchangeId,
        instrument::name::InstrumentNameExchange,
    };

    fn fill(order_id: &str, trade_id: &str) -> UnindexedAccountEvent {
        UnindexedAccountEvent::new(
            ExchangeId::AlpacaBroker,
            AccountEventKind::Trade(Trade::new(
                TradeId::new(trade_id),
                OrderId::new(order_id),
                InstrumentNameExchange::new("SPY"),
                StrategyId::unknown(),
                Timestamp::UNIX_EPOCH,
                Side::Sell,
                dec!(1),
                dec!(1),
                None,
                AssetFees::new(AssetNameExchange::new("usd"), Decimal::ZERO, None),
            )),
        )
    }

    fn update(order_id: &str, trade_id: &str) -> Update {
        Update {
            facts: None,
            events: vec![fill(order_id, trade_id)],
        }
    }

    /// The trade id and origin of each trade in `updates`, in order.
    fn trades(updates: &[Update]) -> Vec<(String, TradeOrigin)> {
        updates
            .iter()
            .flat_map(|update| &update.events)
            .filter_map(|event| match &event.kind {
                AccountEventKind::Trade(trade) => Some((trade.id.0.to_string(), trade.origin)),
                _ => None,
            })
            .collect()
    }

    fn tracker(placed: &[&str]) -> OriginTracker {
        let orders = PlacedOrders::default();
        orders.insert(placed.iter().copied());
        OriginTracker::new(orders)
    }

    /// Holds `update` of `id`, as the stream does for [`Route::Hold`].
    fn hold(tracker: &mut OriginTracker, id: &str, update: Update, now: Instant) {
        assert_eq!(tracker.route(id, None, true), Route::Hold);
        tracker.hold(SmolStr::new(id), update, now);
    }

    fn facts(id: &str, replaces: Option<&str>, replaced_by: Option<&str>) -> ReplaceFacts {
        ReplaceFacts {
            event: super::super::replace::ReplaceEvent::Other,
            id: SmolStr::new(id),
            cid: ClientOrderId::new("c"),
            replaces: replaces.map(SmolStr::new),
            replaced_by: replaced_by.map(SmolStr::new),
            filled: None,
        }
    }

    #[test]
    fn only_a_broker_origin_is_a_liquidation() {
        assert_eq!(origin_of(Some("broker")), TradeOrigin::Liquidation);
        for other in [None, Some(""), Some("client"), Some("Broker")] {
            assert_eq!(origin_of(other), TradeOrigin::Order, "{other:?}");
        }
    }

    #[test]
    fn a_fill_of_an_order_this_client_placed_passes_and_any_other_fill_waits() {
        let mut tracker = tracker(&["ours"]);
        assert_eq!(
            tracker.route("ours", None, true),
            Route::Pass(TradeOrigin::Order)
        );
        assert_eq!(
            tracker.route("theirs", None, false),
            Route::Pass(TradeOrigin::Order)
        );
        assert_eq!(tracker.route("theirs", None, true), Route::Hold);
        assert!(tracker.take_reads().is_empty(), "routing asks for no read");
    }

    #[test]
    fn a_read_releases_the_held_events_in_order_with_its_origin_and_serves_later_fills() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        hold(&mut tracker, "broker-1", update("broker-1", "t1"), now);
        // Every later event of the order waits behind it, a fill or not.
        assert_eq!(tracker.route("broker-1", None, false), Route::Hold);
        tracker.hold(SmolStr::new("broker-1"), update("broker-1", "t2"), now);
        // Another order's events do not.
        assert_eq!(
            tracker.route("other", None, false),
            Route::Pass(TradeOrigin::Order)
        );
        assert_eq!(
            tracker.take_reads(),
            [SmolStr::new("broker-1")],
            "one read per order"
        );
        assert_eq!(tracker.next_deadline(), Some(now + ORIGIN_HOLD));

        let released = tracker.process_read(
            &SmolStr::new("broker-1"),
            Ok(Some(TradeOrigin::Liquidation)),
        );
        assert_eq!(
            trades(&released),
            [
                ("t1".to_owned(), TradeOrigin::Liquidation),
                ("t2".to_owned(), TradeOrigin::Liquidation)
            ]
        );
        assert_eq!(tracker.next_deadline(), None);
        assert_eq!(
            tracker.route("broker-1", None, true),
            Route::Pass(TradeOrigin::Liquidation),
            "the origin read serves the order's later fills"
        );
    }

    #[test]
    fn a_read_that_fails_or_finds_nothing_releases_the_fills_as_ordinary() {
        // A not-found answer is kept; after a failure the next fill reads the order again.
        for (read, next) in [
            (Ok(None), Route::Pass(TradeOrigin::Order)),
            (Err("timed out".to_owned()), Route::Hold),
        ] {
            let mut tracker = tracker(&[]);
            hold(&mut tracker, "o", update("o", "t1"), Instant::now());
            let released = tracker.process_read(&SmolStr::new("o"), read.clone());
            assert_eq!(
                trades(&released),
                [("t1".to_owned(), TradeOrigin::Order)],
                "{read:?}"
            );
            assert_eq!(tracker.route("o", None, true), next, "{read:?}");
        }
    }

    #[test]
    fn a_fill_held_while_its_orders_read_is_in_flight_waits_for_that_read() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        hold(&mut tracker, "o", update("o", "t1"), now);
        assert_eq!(tracker.take_reads(), [SmolStr::new("o")]);
        let expired = tracker.expire(now + ORIGIN_HOLD);
        assert_eq!(trades(&expired), [("t1".to_owned(), TradeOrigin::Order)]);
        // The first read is still in flight: the next fill waits for it, with no second read.
        hold(&mut tracker, "o", update("o", "t2"), now + ORIGIN_HOLD);
        assert!(tracker.take_reads().is_empty(), "no second read in flight");
        let released = tracker.process_read(&SmolStr::new("o"), Ok(Some(TradeOrigin::Liquidation)));
        assert_eq!(
            trades(&released),
            [("t2".to_owned(), TradeOrigin::Liquidation)]
        );
        // Answered, so a later read of the order can be asked for again.
        let mut tracker = self::tracker(&[]);
        hold(&mut tracker, "o", update("o", "t1"), now);
        tracker.take_reads();
        tracker.process_read(&SmolStr::new("o"), Err("failed".to_owned()));
        hold(&mut tracker, "o", update("o", "t2"), now);
        assert_eq!(tracker.take_reads(), [SmolStr::new("o")]);
    }

    #[test]
    fn a_disconnect_forgets_the_reads_in_flight() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        hold(&mut tracker, "o", update("o", "t1"), now);
        tracker.take_reads();
        tracker.flush();
        hold(&mut tracker, "o", update("o", "t2"), now);
        assert_eq!(
            tracker.take_reads(),
            [SmolStr::new("o")],
            "read again after the disconnect dropped the first read"
        );
    }

    #[test]
    fn a_fill_of_an_order_sent_with_a_client_order_id_this_client_recorded_passes() {
        let placed = PlacedOrders::default();
        placed.insert_cid("my-cid");
        let mut tracker = OriginTracker::new(placed);
        assert_eq!(
            tracker.route("new-id", Some("my-cid"), true),
            Route::Pass(TradeOrigin::Order)
        );
        assert_eq!(
            tracker.route("new-id", Some("their-cid"), true),
            Route::Hold
        );
        assert_eq!(tracker.route("new-id", None, true), Route::Hold);
    }

    #[test]
    fn the_known_origin_is_a_read_origin_or_an_order_this_client_placed() {
        let mut tracker = tracker(&["ours"]);
        hold(
            &mut tracker,
            "broker-1",
            update("broker-1", "t1"),
            Instant::now(),
        );
        assert_eq!(tracker.known_origin("broker-1"), None, "not read yet");
        tracker.process_read(
            &SmolStr::new("broker-1"),
            Ok(Some(TradeOrigin::Liquidation)),
        );
        assert_eq!(
            tracker.known_origin("broker-1"),
            Some(TradeOrigin::Liquidation)
        );
        assert_eq!(tracker.known_origin("ours"), Some(TradeOrigin::Order));
        assert_eq!(tracker.known_origin("theirs"), None);
    }

    #[test]
    fn a_hold_that_runs_out_releases_the_fills_as_ordinary_and_a_late_read_serves_later_ones() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        hold(&mut tracker, "o", update("o", "t1"), now);
        assert!(
            tracker
                .expire(now + ORIGIN_HOLD - Duration::from_millis(1))
                .is_empty()
        );
        let released = tracker.expire(now + ORIGIN_HOLD);
        assert_eq!(trades(&released), [("t1".to_owned(), TradeOrigin::Order)]);
        assert_eq!(tracker.next_deadline(), None);

        let late = tracker.process_read(&SmolStr::new("o"), Ok(Some(TradeOrigin::Liquidation)));
        assert!(late.is_empty(), "nothing is held any more: {late:?}");
        assert_eq!(
            tracker.route("o", None, true),
            Route::Pass(TradeOrigin::Liquidation)
        );
    }

    #[test]
    fn holds_run_out_oldest_first() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        hold(&mut tracker, "a", update("a", "t1"), now);
        hold(
            &mut tracker,
            "b",
            update("b", "t2"),
            now + Duration::from_secs(1),
        );
        let released = tracker.expire(now + ORIGIN_HOLD);
        assert_eq!(trades(&released), [("t1".to_owned(), TradeOrigin::Order)]);
        assert_eq!(
            tracker.next_deadline(),
            Some(now + Duration::from_secs(1) + ORIGIN_HOLD)
        );
    }

    #[test]
    fn a_disconnect_releases_every_held_fill_as_ordinary_and_drops_the_reads_not_taken() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        hold(&mut tracker, "a", update("a", "t1"), now);
        hold(&mut tracker, "b", update("b", "t2"), now);
        let released = tracker.flush();
        assert_eq!(
            trades(&released),
            [
                ("t1".to_owned(), TradeOrigin::Order),
                ("t2".to_owned(), TradeOrigin::Order)
            ]
        );
        assert!(tracker.take_reads().is_empty());
        assert_eq!(tracker.next_deadline(), None);
    }

    #[test]
    fn past_the_bound_on_orders_held_a_fill_passes_as_ordinary() {
        let mut tracker = tracker(&[]);
        let now = Instant::now();
        for n in 0..HELD_ORDERS {
            let id = format!("o{n}");
            hold(&mut tracker, &id, update(&id, "t"), now);
        }
        assert_eq!(
            tracker.route("one-more", None, true),
            Route::Pass(TradeOrigin::Order)
        );
        assert_eq!(
            tracker.route("o0", None, false),
            Route::Hold,
            "a held order still holds"
        );
    }

    #[test]
    fn a_correction_of_a_broker_fill_carries_the_origin_on_its_replacement() {
        let AccountEventKind::Trade(replacement) = fill("o", "t2").kind else {
            unreachable!("a fill is a trade")
        };
        let mut event = UnindexedAccountEvent::new(
            ExchangeId::AlpacaBroker,
            AccountEventKind::TradeAmended(crate::trade::TradeAmendment {
                instrument: InstrumentNameExchange::new("SPY"),
                order_id: OrderId::new("o"),
                time_exchange: Timestamp::UNIX_EPOCH,
                original: Some(TradeId::new("t1")),
                kind: TradeAmendmentKind::Corrected { replacement },
            }),
        );
        set_origin(&mut event, TradeOrigin::Liquidation);
        let AccountEventKind::TradeAmended(amendment) = event.kind else {
            unreachable!("still an amendment")
        };
        let TradeAmendmentKind::Corrected { replacement } = amendment.kind else {
            unreachable!("still a correction")
        };
        assert_eq!(replacement.origin, TradeOrigin::Liquidation);
    }

    #[test]
    fn the_replacement_of_an_order_this_client_placed_is_the_clients_too() {
        // Named by the replacement's events (`replaces`) ...
        let placed = PlacedOrders::default();
        placed.insert(["old"]);
        placed.learn_replace(&facts("new", Some("old"), None));
        assert!(placed.contains("new"));
        // ... or by the old order's `pending_replace` or `replaced` (`replaced_by`).
        let placed = PlacedOrders::default();
        placed.insert(["old"]);
        placed.learn_replace(&facts("old", None, Some("new")));
        assert!(placed.contains("new"));
        // Not another client's order's replacement.
        let placed = PlacedOrders::default();
        placed.learn_replace(&facts("new", Some("old"), None));
        placed.learn_replace(&facts("old", None, Some("new")));
        assert!(!placed.contains("new"));
    }

    #[test]
    fn a_fill_of_the_replacement_of_an_order_this_client_placed_passes_without_a_read() {
        let mut tracker = tracker(&["old"]);
        tracker.learn_replace(&facts("new", Some("old"), None));
        assert_eq!(
            tracker.route("new", None, true),
            Route::Pass(TradeOrigin::Order)
        );
    }
}
