//! Resting orders, held in the order a venue would match them.

use crate::cash_flow::CashFlow;
use crate::margin::MarginEffect;
use crate::order::{
    Order, TimeInForce, UnindexedOrder,
    id::ClientOrderId,
    request::ReduceOnly,
    state::{ActiveOrderState, Open},
};
use fnv::{FnvHashMap, FnvHashSet};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side, asset::name::AssetNameExchange, exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, hash_map::Entry};
use thiserror::Error;

/// An open order held by a simulated venue.
pub type OpenOrder = Order<ExchangeId, InstrumentNameExchange, Open>;

/// Shares of a stock a venue located for an account to borrow, which count until their locate
/// lapses. See [`StockBorrowModel`](crate::stock_borrow::StockBorrowModel)'s `# Locates`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct LocatedShares {
    /// How many.
    pub shares: Decimal,
    /// The first instant they no longer count.
    pub until: Timestamp,
}

impl LocatedShares {
    /// `located`, or `None` if it has lapsed at `now` or is of no shares.
    pub(super) fn live(located: Option<Self>, now: Timestamp) -> Option<Self> {
        located.filter(|located| now < located.until && located.shares > Decimal::ZERO)
    }

    /// Both, less what has lapsed at `now`, taken to lapse when the first of them does.
    pub(super) fn join(a: Option<Self>, b: Option<Self>, now: Timestamp) -> Option<Self> {
        match (Self::live(a, now), Self::live(b, now)) {
            (Some(a), Some(b)) => Some(Self {
                shares: a.shares + b.shares,
                until: a.until.min(b.until),
            }),
            (a, b) => a.or(b),
        }
    }

    /// No more than `shares` of them.
    pub(super) fn at_most(self, shares: Decimal) -> Self {
        Self {
            shares: self.shares.min(shares),
            ..self
        }
    }
}

/// The balance a venue is holding against one resting order.
///
/// Recorded so the venue settles on a fill, and releases on a cancel, **exactly** what it took when
/// the order rested — rather than recomputing an amount that a changed fee model or contract size
/// could make disagree with the one the client was told about. A CFD fill is the exception: what
/// it costs depends on the position it trades against, which can move while the order rests, so
/// its hold is released and the fill costed afresh (see `SimulatedVenue`'s reserved balances). So
/// is a fill under a dated fee model whose schedule changed while the order rested. A resting
/// option order's hold is restated as the position and the orders before it change.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct Reservation {
    /// The asset the order pays with: quote for a buy or a CFD, base for a spot sell.
    pub asset: AssetNameExchange,
    /// How much of it is held, inclusive of the fee the fill will charge. For a CFD, net of what
    /// the fill will pay back by closing a position, so an order that only reduces one holds
    /// nothing.
    ///
    /// Held against the order's **unfilled** quantity alone — its whole quantity for an order that
    /// rested without trading, and the remainder alone for one the book filled in part before it
    /// rested, or one a configured `initial_state` seeded already part-filled.
    pub amount: Decimal,
    /// How much of [`amount`](Self::amount) a margin account lent the order when it was placed,
    /// repaid if the order ends unfilled. Zero on a cash account, for an order whose effect is
    /// not [`Borrow`](MarginEffect::Borrow), and for an order the account could pay for itself.
    pub borrowed: Decimal,
    /// What the asset's minimum borrow lent the order beyond its shortfall, which is free balance
    /// rather than held. Repaid with [`borrowed`](Self::borrowed) if the order ends before it fills
    /// in full, and left owed once it does. Zero when the order's loan was its shortfall.
    pub excess_borrowed: Decimal,
    /// What the order does to the account's loans, resolved from its request and the venue's
    /// default at placement, so that a resting order's later fill borrows or repays as it
    /// was placed to.
    pub effect: MarginEffect,
    /// What a margin account charged for [`borrowed`](Self::borrowed) when it lent it, interest and
    /// any locate fee, not yet reported. Empty unless the order borrowed when it rested or was held
    /// and has traded nothing since: the charge on a loan a fill takes is reported after that fill.
    ///
    /// The balance restated when the order rested already includes the charge. Its cash flow is
    /// held back because nothing has traded: no position exists yet for it to belong to. The
    /// venue takes it from here and reports it after the order's first fill, or with the order's
    /// end if it never fills (a cancel, an expiry, or a fill the account can no longer afford),
    /// stamped at that instant.
    ///
    /// An order still open when a run stops has reported neither. Its balance includes the charge,
    /// but no cash flow reports it until the order is cancelled or expires.
    pub unreported_interest: Vec<CashFlow<AssetNameExchange, InstrumentNameExchange>>,
    /// The shares it [`borrowed`](Self::borrowed) that a stock borrow model located, until their
    /// locate lapses, or `None` if they needed none. Those repaid before then are still located,
    /// for the account's next short.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub located: Option<LocatedShares>,
}

impl Reservation {
    /// The loan the order took that it has not spent: what is repaid if it ends unfilled.
    pub fn loan(&self) -> Decimal {
        self.borrowed + self.excess_borrowed
    }
}

/// One resting order, and whatever the venue is holding against it.
///
/// The two are one value rather than two collections because they have exactly one lifetime: an
/// order that leaves the book takes its reservation with it, and a reservation that outlives its
/// order is held against nothing.
///
/// `#[non_exhaustive]`, so what the venue keeps about a resting order can grow without breaking
/// a caller: build one with [`new`](Self::new).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct RestingOrder {
    pub order: OpenOrder,
    /// What the venue holds against [`order`](Self::order), or `None` if it holds nothing.
    ///
    /// `None` for an order that arrived through a configured `initial_state`: the venue did not
    /// take that balance and has nothing of its own to give back. See [`OpenOrders`].
    pub reservation: Option<Reservation>,
    /// When the order expires, if its time in force does not say so itself. For a
    /// [`TimeInForce::GoodUntilEndOfDay`] order, the first instant after its session's close (one
    /// nanosecond after, the clock's resolution), so that what trades at the close itself can
    /// still fill it. Resolved by the venue when it accepted the order, so neither an amend nor a
    /// later change of calendar moves it.
    ///
    /// `None` for every other order, and for a day order on a venue with no session calendar. A
    /// [`TimeInForce::GoodTillDate`] order's deadline is its `expiry`, read off its time in force:
    /// see [`expires_at`](Self::expires_at).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<Timestamp>,
    /// When the order joined its price's queue, where that is not its [`Open::time_exchange`].
    ///
    /// An amend that keeps the order's place, and a partial fill, still stamp
    /// [`Open::time_exchange`] with when the venue made them, so the place is kept here. `None`
    /// for every other order, which joined its queue at its `time_exchange`: see
    /// [`queued_at`](Self::queued_at).
    ///
    /// Read only for an order on a queue: [`OpenOrders::insert`] and
    /// [`OpenOrders::from_entries`] rank a queued order by it as given, and ignore it for a held
    /// order or one with no price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept_place_since: Option<Timestamp>,
    /// When the session opens that the order arrived outside of, if it arrived while its
    /// instrument's session was closed and the venue queued it for the open. Until then the venue
    /// refuses to amend it, as a live broker refuses to replace an order it has queued, and no
    /// observation of the market as it was before then trades with it, however late that is given.
    /// See [`ClosedSessionPolicy`](crate::client::mock::ClosedSessionPolicy).
    ///
    /// The refusal ends at the open itself, not at the order's first match: from the open, the
    /// order can be amended as any other, against no market until one is observed in the session.
    /// `None` for every other order. An amend keeps it, though none can be made before it passes,
    /// and nothing clears it once it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_until: Option<Timestamp>,
    /// How many amends of a client's the venue has made to the order, which an
    /// [`AmendRule::AtMost`](crate::rules::AmendRule::AtMost) limits. An amend the venue refused,
    /// and a change made from outside any client
    /// ([`SimulatedVenue::modify_externally`](crate::exchange::mock::SimulatedVenue::modify_externally)),
    /// count for nothing. Kept when an amend gives the order a new venue order id, since it is
    /// still the same order. An order seeded through
    /// [`MockExecutionConfig::initial_state`](crate::client::mock::MockExecutionConfig::initial_state)
    /// starts at zero, whatever its venue counted before; that changes nothing today, since the
    /// venue refuses every client amend of a seeded order.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub amends: u32,
    /// How much was displayed at the order's price ahead of it when it joined its queue, less what
    /// has traded or left since, if the venue models the queue and knows it: see
    /// [`QueueModel`](crate::fill::QueueModel).
    ///
    /// Excludes this account's own orders, which are ranked by [`queued_at`](Self::queued_at). `None`
    /// is "not known", which is not zero: the order is judged as if the queue were ignored. Zero
    /// is a known queue with nothing left ahead, as an order has that has part-filled, or joined
    /// at a better price than the book displayed. A quantity below zero, which only an edited
    /// snapshot holds, is read as zero.
    ///
    /// A venue that does not model the queue books every order with none, and carries what an
    /// order holds unchanged, as a snapshot restored into it may: it reads it as unknown.
    ///
    /// Kept by an amend that keeps the order's place and by a part fill, which sets a known
    /// quantity to zero; reset by an amend that loses it ([`Rank::Lost`]), which the venue then
    /// works out afresh.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_ahead: Option<Decimal>,
    /// The order's reduce-only flag, as it arrived: what
    /// [`OrderRules::min_notional_scope`](crate::rules::OrderRules::min_notional_scope) reads when
    /// the venue checks the order again, on an amend or when a held market order is priced. On
    /// arrival the venue reads the request's own flag, and a held limit order released to the book
    /// keeps the flag it was held with.
    ///
    /// The venue does not otherwise enforce it: the engine cuts a reduce-only order's fills at its
    /// position. An order seeded through
    /// [`MockExecutionConfig::initial_state`](crate::client::mock::MockExecutionConfig::initial_state)
    /// carries none and is kept as [`ReduceOnly::No`]. Kept by an amend.
    #[serde(default, skip_serializing_if = "is_not_reduce_only")]
    pub reduce_only: ReduceOnly,
}

/// Whether `reduce_only` is [`ReduceOnly::No`]: serde's test for leaving a
/// [`RestingOrder::reduce_only`] of `No` out.
fn is_not_reduce_only(reduce_only: &ReduceOnly) -> bool {
    *reduce_only == ReduceOnly::No
}

/// Whether `count` is zero: serde's test for leaving an [`RestingOrder::amends`] of zero out.
fn is_zero(count: &u32) -> bool {
    *count == 0
}

/// Refuses a quantity ahead of an order that is below zero: see [`RestingOrder::queue_ahead`].
fn assert_queue_ahead(queue_ahead: Option<Decimal>) {
    assert!(
        queue_ahead.is_none_or(|ahead| ahead >= Decimal::ZERO),
        "a quantity ahead of an order in its queue is {queue_ahead:?}, below zero"
    );
}

impl RestingOrder {
    /// `order` holding `reservation`, with no deadline of its own.
    pub fn new(order: OpenOrder, reservation: Option<Reservation>) -> Self {
        Self {
            order,
            reservation,
            deadline: None,
            kept_place_since: None,
            queued_until: None,
            amends: 0,
            queue_ahead: None,
            reduce_only: ReduceOnly::No,
        }
    }

    /// This order with `reduce_only` as its flag: see [`reduce_only`](Self::reduce_only).
    #[must_use]
    pub fn with_reduce_only(self, reduce_only: ReduceOnly) -> Self {
        Self {
            reduce_only,
            ..self
        }
    }

    /// This order with `deadline` as its own: see [`deadline`](Self::deadline).
    #[must_use]
    pub fn with_deadline(self, deadline: Option<Timestamp>) -> Self {
        Self { deadline, ..self }
    }

    /// This order with `queue_ahead` ahead of it in its queue: see
    /// [`queue_ahead`](Self::queue_ahead).
    ///
    /// # Panics
    /// If `queue_ahead` is below zero: nothing is ahead of an order by less than nothing.
    #[must_use]
    pub fn with_queue_ahead(self, queue_ahead: Option<Decimal>) -> Self {
        assert_queue_ahead(queue_ahead);
        Self {
            queue_ahead,
            ..self
        }
    }

    /// When the order joined its price's queue, which ranks it behind the orders at its price that
    /// joined before it: [`kept_place_since`](Self::kept_place_since), else its
    /// [`Open::time_exchange`].
    pub fn queued_at(&self) -> Timestamp {
        self.kept_place_since
            .unwrap_or(self.order.state.time_exchange)
    }

    /// The instant the order retires at of its own accord, or `None` if it works until cancelled:
    /// its [`deadline`](Self::deadline), else a [`TimeInForce::GoodTillDate`]'s `expiry`.
    pub fn expires_at(&self) -> Option<Timestamp> {
        self.deadline.or(match self.order.time_in_force {
            TimeInForce::GoodTillDate { expiry } => Some(expiry),
            _ => None,
        })
    }

    /// Whether an observation of the market at `as_of` can trade with the order: not if the order
    /// is [`queued`](Self::queued_until) for an open after it, which an observation of the session
    /// before, given late, is from.
    pub(crate) fn meets_market_of(&self, as_of: Timestamp) -> bool {
        self.queued_until.is_none_or(|opens| opens <= as_of)
    }

    /// Whether an observation of the market at `as_of` that releases held orders releases this
    /// one: if it [`meets`](Self::meets_market_of) that market, and arrived before
    /// `arrived_before`, where that is given. A held order cannot be amended, so its
    /// [`Open::time_exchange`] is when it arrived.
    pub(crate) fn released_by(&self, arrived_before: Option<Timestamp>, as_of: Timestamp) -> bool {
        self.meets_market_of(as_of)
            && arrived_before.is_none_or(|before| self.order.state.time_exchange < before)
    }
}

/// An order [`OpenOrders::insert`] refused, because another is already resting under its
/// [`ClientOrderId`].
///
/// Holds the refused order and its reservation, untouched. Boxed because an order is large and the
/// refusal is the rare path.
#[derive(Debug, Clone, Error)]
#[error("an order is already resting under {}", .0.order.key.cid)]
pub struct AlreadyResting(pub Box<RestingOrder>);

/// An amend [`OpenOrders::amend`] refused, because no order is queued under its
/// [`ClientOrderId`]: none rests under it, or the one that does is held or has no price.
///
/// Holds the refused order and its reservation, untouched, as [`AlreadyResting`] does.
#[derive(Debug, Clone, Error)]
#[error("no order is queued under {}", .0.order.key.cid)]
pub struct NotQueued(pub Box<RestingOrder>);

/// What an amend does to an order's place in its queue: see [`OpenOrders::amend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rank {
    /// It keeps its place: only its quantity was lowered.
    Kept,
    /// It goes behind every order already queued at its new price, as if it arrived now.
    Lost,
}

/// One order's place in one side of one instrument's queue.
///
/// Ordered so that a [`BTreeMap`]'s ascending iteration is **best first** for the side it belongs
/// to. Derived field order is the priority rule: price, then arrival, then insertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct QueuePosition {
    /// The order's price, ranked for its side: negated on the buy side, so the **highest** bid and
    /// the **lowest** offer both sort first.
    price_rank: Decimal,
    /// When the order joined the queue ([`RestingOrder::queued_at`]). Earlier is matched first,
    /// at equal price.
    queued_at: Timestamp,
    /// Insertion sequence, which breaks the tie between two orders accepted at the same instant.
    ///
    /// Without it two such orders compare equal and a `BTreeMap` keeps only one of them.
    seq: u64,
}

impl QueuePosition {
    fn new(side: Side, price: Decimal, queued_at: Timestamp, seq: u64) -> Self {
        Self {
            price_rank: match side {
                Side::Buy => -price,
                Side::Sell => price,
            },
            queued_at,
            seq,
        }
    }
}

/// A venue's open orders, indexed for lookup by id **and** for matching in price-time order.
///
/// # Why two indices
///
/// The two accesses want opposite things. Cancelling an order, and answering a snapshot, address
/// one order by [`ClientOrderId`]. Matching a tick walks an instrument's orders from the best price
/// down, and must stop as soon as the price stops crossing.
///
/// Holding only the map makes matching a sort of every open order on every tick. Holding only the
/// queues makes a cancel a scan. The map owns the orders, the queues hold ids.
///
/// # Why price-time and not "whatever the map yields"
///
/// A tick that crosses two resting orders with only enough balance to fill one fills whichever
/// comes first. Read off a hash map, that is an arbitrary choice which a rebuild or a different
/// `ClientOrderId` can silently reverse, so two runs of one backtest need not agree. Price-time
/// priority is both the reproducible rule and the one real venues use.
///
/// # Orders with no price, and held orders
///
/// An order resting without a limit price cannot be ranked against one, and is not a thing a venue
/// holds: an order with no price to wait at has nothing to wait for. Such an order is kept in the
/// map — a snapshot must report everything the account holds — but is absent from the queues, so
/// matching can never reach it. It arrives one of two ways:
/// - through a configured `initial_state`, and then nothing matches it, ever;
/// - through [`hold`](Self::hold): a market order the venue is holding until its instrument's
///   next bar, or its next fresh observation.
///
/// A held order is kept off the queues whether or not it carries a price: a limit order that
/// arrived on a stale market waits for the venue to release it, and only then joins the book, if
/// anything is left of it. Held orders are kept in a fourth index, per instrument and in arrival
/// order, which [`take_held`](Self::take_held) empties when what they wait for arrives.
///
/// # Why a third index for deadlines
///
/// A [`TimeInForce::GoodTillDate`] order retires at a stated instant, as does a
/// [`TimeInForce::GoodUntilEndOfDay`] order whose venue resolved a session close for it (its
/// [`RestingOrder::deadline`]), and the venue sweeps for such orders on every clock advance *and*
/// every market tick. Neither of the other two indices can
/// answer "which orders are past their deadline": a deadline is unrelated to price, so the
/// price-time queues cannot be walked with a `take_while` the way matching walks them, and the map
/// is unordered. Answering from either would mean scanning every open order on every tick.
///
/// A third index therefore holds **only** the orders that have a deadline, keyed by it. A sweep is
/// a range query that stops at the first order still working, so it costs nothing when nothing can
/// expire — which is every venue whose orders are all `GoodUntilCancelled`, including every
/// market-order-only backtest.
///
/// # Reservations, and the ones that are not there
///
/// An order the venue booked itself carries the [`Reservation`] the venue took for it, so a fill
/// settles and a cancel releases the same amount that was held — see [`RestingOrder`].
///
/// An order seeded by a configured `initial_state` carries `None`, because the venue never took
/// anything for it. Cancelling such an order therefore releases nothing and restates no balance.
/// That is the honest answer rather than a convenient one: the snapshot says an order is resting
/// and says what the balances are, but not which order any held portion belongs to, so a venue
/// that credited a release would be inventing the amount.
#[derive(Debug, Default)]
pub struct OpenOrders {
    by_id: FnvHashMap<ClientOrderId, RestingOrder>,
    /// Per instrument and side, best first. Values are keys into [`by_id`](Self::by_id).
    queues: FnvHashMap<(InstrumentNameExchange, Side), BTreeMap<QueuePosition, ClientOrderId>>,
    /// Every order carrying a deadline, earliest first — see the type's note on deadlines.
    ///
    /// Keyed on `(deadline, cid)` rather than on the deadline alone because two orders can share
    /// one instant. No further tie-break is needed: a [`ClientOrderId`] is unique across open
    /// orders, since [`by_id`](Self::by_id) is keyed by it, so the pair is already total — and
    /// therefore a sweep's order is reproducible between runs.
    expiries: BTreeSet<(Timestamp, ClientOrderId)>,
    /// Orders held on each instrument, earliest arrival first — see the type's note on held
    /// orders. Values are keys into [`by_id`](Self::by_id).
    held: FnvHashMap<InstrumentNameExchange, Vec<ClientOrderId>>,
    /// The held orders that carry a price, which are therefore in the map but not on the queues.
    ///
    /// Kept apart from [`held`](Self::held) because it outlives it: an order handed out by
    /// [`take_held`](Self::take_held) is no longer held but is still off the queues until its
    /// caller removes it.
    unqueued: FnvHashSet<ClientOrderId>,
    /// Monotone across every instrument, so insertion order is total even across queues.
    seq: u64,
}

impl OpenOrders {
    /// Inserts `resting`, the order with what is held against it and its own deadline if any,
    /// unless an order is already resting under its [`ClientOrderId`].
    ///
    /// A priced order joins its queue behind every order at its price whose
    /// [`queued_at`](RestingOrder::queued_at) is no later than its own: price, then that time,
    /// then insertion.
    ///
    /// # Errors
    /// [`AlreadyResting`], carrying `resting` back untouched, if an order is already held under
    /// its id. The book is left exactly as it was: the order already resting keeps its queue
    /// position, its deadline and its own reservation. The reservation is handed back rather than
    /// dropped because it may already be held against the account, and only the caller knows the
    /// ledger to give it back to.
    ///
    /// The reservation is `None` only for an order the venue did not book itself — see the type's
    /// note on reservations. It is part of what is inserted rather than a later setter so that an
    /// order cannot reach the book in a state where what is held against it has not yet been
    /// decided. Likewise the deadline, which the type's note on deadlines indexes on insertion.
    pub fn insert(&mut self, resting: RestingOrder) -> Result<(), AlreadyResting> {
        self.index(resting, true)
    }

    /// Inserts `resting` as [`insert`](Self::insert) does, putting it on the price-time queues if
    /// it carries a price and `queue` asks for that.
    fn index(&mut self, resting: RestingOrder, queue: bool) -> Result<(), AlreadyResting> {
        let cid = resting.order.key.cid.clone();
        let vacant = match self.by_id.entry(cid.clone()) {
            Entry::Occupied(_) => return Err(AlreadyResting(Box::new(resting))),
            Entry::Vacant(vacant) => vacant,
        };

        if let Some(expiry) = resting.expires_at() {
            self.expiries.insert((expiry, cid));
        }

        if queue {
            Self::enqueue(&mut self.queues, &mut self.seq, &resting);
        }

        vacant.insert(resting);
        Ok(())
    }

    /// Files `resting` behind everything already queued at its price and instant, if it has a
    /// price. Takes the two fields it writes rather than `self`, so a caller holding a borrow of
    /// [`by_id`](Self::by_id) can still call it.
    fn enqueue(
        queues: &mut FnvHashMap<
            (InstrumentNameExchange, Side),
            BTreeMap<QueuePosition, ClientOrderId>,
        >,
        seq: &mut u64,
        resting: &RestingOrder,
    ) {
        let order = &resting.order;
        let Some(price) = order.price else {
            return;
        };
        *seq += 1;
        queues
            .entry((order.key.instrument.clone(), order.side))
            .or_default()
            .insert(
                QueuePosition::new(order.side, price, resting.queued_at(), *seq),
                order.key.cid.clone(),
            );
    }

    /// Replaces the order queued under `order`'s [`ClientOrderId`] with `order`, holding
    /// `reservation` against it, and returns the order it replaced with what was held against
    /// that.
    ///
    /// `order` is the same order amended: its key, side, kind and time in force are the queued
    /// order's, and only its price, quantity and state differ. Its deadline is therefore the
    /// same, and stays indexed.
    ///
    /// - [`Rank::Kept`] leaves it where it was in its queue. Its price must be the queued order's,
    ///   which is where it was filed. Its [`Open::time_exchange`] may move: the instant it joined
    ///   the queue is kept as [`RestingOrder::kept_place_since`], and what stands ahead of it
    ///   ([`RestingOrder::queue_ahead`]) stays.
    /// - [`Rank::Lost`] files it behind every order queued at its price and
    ///   [`Open::time_exchange`], as [`insert`](Self::insert) files an arriving order. What stood
    ///   ahead of it is no longer known: the caller sets what stands ahead of it now.
    ///
    /// # Errors
    /// [`NotQueued`], carrying `order` and `reservation` back untouched, if no order is queued
    /// under its id: none rests there, or the one that does is held, or has no price. The book is
    /// left exactly as it was.
    ///
    /// # Panics
    /// If `order` is not the queued order amended (another side, kind or time in force), or if
    /// [`Rank::Kept`] is asked for with another price. Either would leave the order filed in its
    /// queue under terms its entry no longer has.
    pub fn amend(
        &mut self,
        order: OpenOrder,
        reservation: Option<Reservation>,
        rank: Rank,
    ) -> Result<RestingOrder, NotQueued> {
        let cid = order.key.cid.clone();
        self.amend_renaming(&cid, order, reservation, rank)
    }

    /// [`amend`](Self::amend)s the order queued under `from`, moving it to `order`'s
    /// [`ClientOrderId`]: the order keeps its deadline, and its place in its queue under
    /// [`Rank::Kept`], under the new id, and no longer rests under `from`. With `from` equal to
    /// `order`'s id, this is `amend`.
    ///
    /// # Errors
    /// [`NotQueued`], as for `amend`, if no order is queued under `from`.
    ///
    /// # Panics
    /// As for `amend`, and if another order already rests under `order`'s id: the caller checks
    /// that before anything moves.
    pub fn amend_renaming(
        &mut self,
        from: &ClientOrderId,
        order: OpenOrder,
        reservation: Option<Reservation>,
        rank: Rank,
    ) -> Result<RestingOrder, NotQueued> {
        let cid = order.key.cid.clone();
        if !self.is_queued(from) {
            return Err(NotQueued(Box::new(RestingOrder::new(order, reservation))));
        }
        let renamed = *from != cid;
        assert!(
            !(renamed && self.by_id.contains_key(&cid)),
            "OpenOrders renamed {from} to {cid}, which already names an order resting here"
        );
        let Some(replaced) = self.by_id.remove(from) else {
            unreachable!("OpenOrders found {from} queued, which only an order in by_id is");
        };
        let before = &replaced.order;
        assert!(
            before.key.exchange == order.key.exchange
                && before.key.instrument == order.key.instrument
                && before.key.strategy == order.key.strategy
                && before.side == order.side
                && before.kind == order.kind
                && before.time_in_force == order.time_in_force,
            "OpenOrders amended {from} into a different order: only its client order id, price, \
             quantity and state may change"
        );
        // The deadline was fixed when the order was accepted, and an amend does not move it, so
        // its entry among the deadlines stands as it was, under the order's new id.
        if renamed && let Some(expiry) = replaced.expires_at() {
            self.expiries.remove(&(expiry, from.clone()));
            self.expiries.insert((expiry, cid.clone()));
        }
        let mut amended = RestingOrder {
            order,
            reservation,
            deadline: replaced.deadline,
            kept_place_since: None,
            queued_until: replaced.queued_until,
            amends: replaced.amends,
            // What stood ahead of the order stays ahead of it only where it keeps its place.
            queue_ahead: match rank {
                Rank::Kept => replaced.queue_ahead,
                Rank::Lost => None,
            },
            reduce_only: replaced.reduce_only,
        };
        match rank {
            Rank::Kept => {
                assert!(
                    before.price == amended.order.price,
                    "OpenOrders kept {cid}'s queue position while moving its price, which is \
                     where that position is filed"
                );
                let queued_at = replaced.queued_at();
                amended.kept_place_since =
                    (queued_at != amended.order.state.time_exchange).then_some(queued_at);
                if renamed {
                    self.refile(&replaced, &cid);
                }
            }
            Rank::Lost => {
                self.dequeue(&replaced);
                Self::enqueue(&mut self.queues, &mut self.seq, &amended);
            }
        }
        self.by_id.insert(cid, amended);
        Ok(replaced)
    }

    /// Records that the order queued under `cid` has filled in part, and rests what is left of it:
    /// its state becomes `state`, which carries the quantity filled so far, and what is held
    /// against it becomes `reservation`, which covers the unfilled remainder alone.
    ///
    /// The order keeps its place in its queue, its deadline and everything else it carries,
    /// except that a known [`queue_ahead`](RestingOrder::queue_ahead) becomes zero: an order that
    /// has traded has nothing left in front of it. An unknown one stays unknown.
    /// [`Open::time_exchange`] moves to when the venue made the fill, as a state reports when it
    /// was last reported, so the instant the order joined its queue is kept as
    /// [`RestingOrder::kept_place_since`], as [`Rank::Kept`] keeps it for an amend. Nothing is
    /// taken off the queue and filed again, which would give the order a later insertion sequence
    /// and lose it its tie against an order that joined at the same instant.
    ///
    /// # Panics
    /// If no order is queued under `cid`, or if `state` is not a partial fill of it: its
    /// [`Open::filled_quantity`] must be above what the order has filled and below its quantity.
    /// The caller has just read the order off this book, so either is a bug in the venue.
    pub fn record_partial_fill(
        &mut self,
        cid: &ClientOrderId,
        state: Open,
        reservation: Option<Reservation>,
    ) {
        assert!(
            self.is_queued(cid),
            "OpenOrders recorded a partial fill of {cid}, which is not queued"
        );
        let Some(resting) = self.by_id.get_mut(cid) else {
            unreachable!("OpenOrders found {cid} queued, which only an order in by_id is");
        };
        assert!(
            state.filled_quantity > resting.order.state.filled_quantity
                && state.filled_quantity < resting.order.quantity,
            "OpenOrders recorded {} filled of {}, which is not a partial fill of {cid}, which had \
             filled {}",
            state.filled_quantity,
            resting.order.quantity,
            resting.order.state.filled_quantity
        );
        let queued_at = resting.queued_at();
        resting.kept_place_since = (queued_at != state.time_exchange).then_some(queued_at);
        resting.order.state = state;
        resting.reservation = reservation;
        resting.queue_ahead = resting.queue_ahead.map(|_| Decimal::ZERO);
    }

    /// Sets what stands ahead of the order queued under `cid` to `queue_ahead`: see
    /// [`RestingOrder::queue_ahead`]. Moves nothing on the book.
    ///
    /// # Panics
    /// If no order rests under `cid`, or if `queue_ahead` is below zero. The caller has just read
    /// the order off this book, so the first is a bug in the venue.
    pub(crate) fn set_queue_ahead(&mut self, cid: &ClientOrderId, queue_ahead: Option<Decimal>) {
        assert_queue_ahead(queue_ahead);
        let Some(resting) = self.by_id.get_mut(cid) else {
            panic!("OpenOrders set the queue ahead of {cid}, which rests nowhere");
        };
        resting.queue_ahead = queue_ahead;
    }

    /// Sets what is held against the order resting under `cid` to `amount` of `asset`, leaving the
    /// rest of its reservation. Moves nothing on the book.
    ///
    /// # Panics
    /// If no order rests under `cid`, or nothing was reserved for it, as for a seeded one. The
    /// caller has just read its reservation off this book, so either is a bug in the venue.
    pub(crate) fn set_hold(
        &mut self,
        cid: &ClientOrderId,
        asset: AssetNameExchange,
        amount: Decimal,
    ) {
        let reservation = self
            .by_id
            .get_mut(cid)
            .and_then(|resting| resting.reservation.as_mut());
        let Some(reservation) = reservation else {
            panic!("OpenOrders set the hold of {cid}, for which nothing is reserved");
        };
        reservation.asset = asset;
        reservation.amount = amount;
    }

    /// Holds `order` until its venue releases it, with `reservation` held against it: a market
    /// order, or a limit order that arrived on a stale market.
    ///
    /// Kept in the map like any open order, so a snapshot reports it and a cancel finds it, and
    /// queued behind every order already held on its instrument. Kept off the price-time queues
    /// even if it carries a price, so matching never reaches it: only
    /// [`take_held`](Self::take_held) does. A held limit order joins the book only when its caller
    /// [`remove`](Self::remove)s it and [`insert`](Self::insert)s what is left of it.
    ///
    /// # Errors
    /// [`AlreadyResting`], as for [`insert`](Self::insert), leaving the book exactly as it was.
    pub fn hold(&mut self, resting: RestingOrder) -> Result<(), AlreadyResting> {
        let instrument = resting.order.key.instrument.clone();
        let cid = resting.order.key.cid.clone();
        let priced = resting.order.price.is_some();
        self.index(resting, false)?;
        if priced {
            self.unqueued.insert(cid.clone());
        }
        self.held.entry(instrument).or_default().push(cid);
        Ok(())
    }

    /// Whether any order is held on `instrument`.
    pub fn holds(&self, instrument: &InstrumentNameExchange) -> bool {
        self.held.contains_key(instrument)
    }

    /// Whether any order held on `instrument` is still working after `at`: one that does not retire
    /// of its own accord at or before it (see [`RestingOrder::expires_at`]).
    pub fn holds_past(&self, instrument: &InstrumentNameExchange, at: Timestamp) -> bool {
        self.first_held_past(instrument, at).is_some()
    }

    /// The earliest to arrive of the orders held on `instrument` that are still working after `at`:
    /// see [`holds_past`](Self::holds_past).
    pub(crate) fn first_held_past(
        &self,
        instrument: &InstrumentNameExchange,
        at: Timestamp,
    ) -> Option<&RestingOrder> {
        self.held_on(instrument)
            .iter()
            .filter_map(|cid| self.by_id.get(cid))
            .find(|held| held.expires_at().is_none_or(|expiry| expiry > at))
    }

    /// The orders held on `instrument`, earliest arrival first, still held.
    ///
    /// For a caller that releases some of them and leaves the rest waiting: it
    /// [`remove`](Self::remove)s those it releases, which takes them out of the hold too.
    pub fn held_on(&self, instrument: &InstrumentNameExchange) -> &[ClientOrderId] {
        self.held.get(instrument).map_or(&[], Vec::as_slice)
    }

    /// The orders held on `instrument`, earliest arrival first, no longer held.
    ///
    /// Each stays in the map until its caller [`remove`](Self::remove)s it, which is what lets the
    /// caller take its reservation with it.
    pub fn take_held(&mut self, instrument: &InstrumentNameExchange) -> Vec<ClientOrderId> {
        self.held.remove(instrument).unwrap_or_default()
    }

    /// Every order held, on any instrument: by instrument, then earliest arrival
    /// first. A total order, so whatever a caller does with them happens in the same order on
    /// every run.
    pub fn held(&self) -> Vec<ClientOrderId> {
        let mut instruments = self.held.keys().collect::<Vec<_>>();
        instruments.sort_unstable();
        instruments
            .into_iter()
            .flat_map(|instrument| self.held[instrument].iter().cloned())
            .collect()
    }

    /// Whether an order is resting under `cid`.
    pub fn contains(&self, cid: &ClientOrderId) -> bool {
        self.by_id.contains_key(cid)
    }

    /// Whether the order resting under `cid` is on its price-time queue, where matching reaches
    /// it: it has a price, and is not held. See the type's note on held orders.
    pub fn is_queued(&self, cid: &ClientOrderId) -> bool {
        self.by_id
            .get(cid)
            .is_some_and(|resting| resting.order.price.is_some() && !self.unqueued.contains(cid))
    }

    /// Whether the order resting under `cid` is still held until its instrument's next bar or
    /// fresh observation: see [`hold`](Self::hold).
    pub fn is_held(&self, cid: &ClientOrderId) -> bool {
        self.by_id
            .get(cid)
            .is_some_and(|resting| self.held_on(&resting.order.key.instrument).contains(cid))
    }

    /// The order resting under `cid`, with what is held against it.
    pub fn resting_order(&self, cid: &ClientOrderId) -> Option<&RestingOrder> {
        self.by_id.get(cid)
    }

    /// Removes and returns the order held under `cid`, with whatever is held against it.
    pub fn remove(&mut self, cid: &ClientOrderId) -> Option<RestingOrder> {
        let resting = self.by_id.remove(cid)?;
        self.unindex(&resting);
        Some(resting)
    }

    /// Every order whose deadline has been reached by `now`, earliest deadline first.
    ///
    /// "Reached" is inclusive: an order with a deadline of exactly `now` is returned, because a
    /// [`TimeInForce::GoodTillDate`] order stops working *at* its stated instant rather than after
    /// it. The venue relies on this to make a deadline an unconditional cutoff — see
    /// `SimulatedVenue::advance_time`.
    ///
    /// Returned rather than iterated because the caller retires each one, which borrows `self`
    /// mutably. The walk stops at the first order still working, so it costs a single comparison
    /// when nothing is due, whatever the size of the book.
    pub fn expired_as_of(&self, now: Timestamp) -> Vec<ClientOrderId> {
        self.expiries
            .iter()
            .take_while(|(expiry, _)| *expiry <= now)
            .map(|(_, cid)| cid.clone())
            .collect()
    }

    /// Marks the order resting under `cid`, if one does, as queued for the open at `until`: see
    /// [`RestingOrder::queued_until`]. Moves nothing on the book.
    pub(crate) fn queue_until(&mut self, cid: &ClientOrderId, until: Timestamp) {
        if let Some(resting) = self.by_id.get_mut(cid) {
            resting.queued_until = Some(until);
        }
    }

    /// Counts one more client amend made to the order resting under `cid`, if one does: see
    /// [`RestingOrder::amends`]. Moves nothing on the book.
    pub(crate) fn count_amend(&mut self, cid: &ClientOrderId) {
        if let Some(resting) = self.by_id.get_mut(cid) {
            resting.amends = resting.amends.saturating_add(1);
        }
    }

    /// Gives each order with no deadline the one `deadline_for` answers for it, if any, and indexes
    /// it among the deadlines. An order that already retires of its own accord (see
    /// [`RestingOrder::expires_at`]) is not asked. Asked in client order id order, so which order
    /// an error stops at is reproducible.
    ///
    /// # Errors
    /// The first error `deadline_for` returns. The orders asked before it keep the deadlines they
    /// were given.
    pub fn resolve_deadlines<E>(
        &mut self,
        mut deadline_for: impl FnMut(&OpenOrder) -> Result<Option<Timestamp>, E>,
    ) -> Result<(), E> {
        let mut unresolved = self
            .by_id
            .iter()
            .filter(|(_, resting)| resting.expires_at().is_none())
            .map(|(cid, _)| cid.clone())
            .collect::<Vec<_>>();
        unresolved.sort_unstable();

        for cid in unresolved {
            let Some(resting) = self.by_id.get_mut(&cid) else {
                unreachable!("OpenOrders listed {cid} from by_id a moment ago");
            };
            if let Some(deadline) = deadline_for(&resting.order)? {
                resting.deadline = Some(deadline);
                self.expiries.insert((deadline, cid));
            }
        }
        Ok(())
    }

    /// The earliest deadline of any open order, or `None` if none has one.
    pub fn next_expiry(&self) -> Option<Timestamp> {
        self.expiries.first().map(|(expiry, _)| *expiry)
    }

    /// Takes `resting` out of every index that ranks it, leaving [`by_id`](Self::by_id) to its
    /// caller.
    fn unindex(&mut self, resting: &RestingOrder) {
        let order = &resting.order;
        // A queued order is never held, and a held one is never queued: see the type's note on
        // held orders.
        if self.unqueued.remove(&order.key.cid) || order.price.is_none() {
            self.unhold(order);
        } else {
            self.dequeue(resting);
        }

        if let Some(expiry) = resting.expires_at() {
            self.expiries.remove(&(expiry, order.key.cid.clone()));
        }
    }

    pub fn get(&self, cid: &ClientOrderId) -> Option<&OpenOrder> {
        self.by_id.get(cid).map(|resting| &resting.order)
    }

    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// Every open order, in no particular order.
    ///
    /// Callers that need a reproducible sequence must impose one — [`resting`](Self::resting) for
    /// matching, or an explicit sort for a snapshot.
    pub fn iter(&self) -> impl Iterator<Item = &OpenOrder> + '_ {
        self.by_id.values().map(|resting| &resting.order)
    }

    /// Every open order the venue holds nothing against, in no particular order: see
    /// [`RestingOrder::reservation`].
    pub fn iter_unreserved(&self) -> impl Iterator<Item = &OpenOrder> + '_ {
        self.by_id
            .values()
            .filter(|resting| resting.reservation.is_none())
            .map(|resting| &resting.order)
    }

    /// One instrument's resting orders on one side, **best price first** and earliest first within
    /// a price.
    ///
    /// This is the order a venue matches in, so a caller filling against a crossing tick takes them
    /// as they come and stops at the first that does not cross.
    pub fn resting(
        &self,
        instrument: &InstrumentNameExchange,
        side: Side,
    ) -> impl Iterator<Item = &OpenOrder> + '_ {
        self.resting_entries(instrument, side)
            .map(|resting| &resting.order)
    }

    /// [`resting`](Self::resting), each order with what the book keeps beside it, such as when it
    /// joined its queue ([`RestingOrder::queued_at`]).
    pub fn resting_entries(
        &self,
        instrument: &InstrumentNameExchange,
        side: Side,
    ) -> impl Iterator<Item = &RestingOrder> + '_ {
        self.queues
            .get(&(instrument.clone(), side))
            .into_iter()
            .flat_map(|queue| queue.values())
            // `by_id` and `queues` are written only together, so a queued id is always present.
            .filter_map(|cid| self.by_id.get(cid))
    }

    /// Takes `order` out of the held index, if it is still there.
    ///
    /// A held order has left the index already when [`take_held`](Self::take_held) handed it out,
    /// so this finds something only for a held order cancelled or expired before its release.
    fn unhold(&mut self, order: &OpenOrder) {
        let Some(held) = self.held.get_mut(&order.key.instrument) else {
            return;
        };
        held.retain(|cid| *cid != order.key.cid);
        if held.is_empty() {
            self.held.remove(&order.key.instrument);
        }
    }

    fn dequeue(&mut self, resting: &RestingOrder) {
        let Some((key, position)) = self.queue_position(resting) else {
            return;
        };
        let Some(queue) = self.queues.get_mut(&key) else {
            unreachable!("OpenOrders found a queue position in a queue it does not have");
        };
        queue.remove(&position);
        if queue.is_empty() {
            self.queues.remove(&key);
        }
    }

    /// Files the queued order `resting` under `cid` in its place in its queue, for an order moved
    /// to a new client order id that keeps its place.
    fn refile(&mut self, resting: &RestingOrder, cid: &ClientOrderId) {
        let Some((key, position)) = self.queue_position(resting) else {
            return;
        };
        if let Some(filed) = self
            .queues
            .get_mut(&key)
            .and_then(|queue| queue.get_mut(&position))
        {
            *filed = cid.clone();
        }
    }

    /// Where the queued order `resting` is filed: its queue's key and its position in it. `None`
    /// for an order with no price, which is never queued, and, after a debug assertion, for one
    /// whose ranking fields changed while it was on the book.
    fn queue_position(
        &self,
        resting: &RestingOrder,
    ) -> Option<((InstrumentNameExchange, Side), QueuePosition)> {
        let order = &resting.order;
        // Never queued — see the type's note on orders with no price and held orders.
        let price = order.price?;

        let key = (order.key.instrument.clone(), order.side);
        let queue = self.queues.get(&key)?;

        // The position's `seq` is not known from the order, so this finds it by value. Queues are
        // per instrument and side, and an order appears in exactly one, so this is a scan of one
        // instrument's book rather than of every open order.
        let position = queue
            .range(QueuePosition::new(order.side, price, resting.queued_at(), 0)..)
            .find(|(_, queued)| *queued == &order.key.cid)
            .map(|(position, _)| *position);

        // A priced order is queued by `insert` and dequeued only from here, so failing to find one
        // means its `price`, `side` or `queued_at` changed while it was on the book: the range
        // above no longer covers where it was filed. That silently leaves a queued id with no
        // order behind it, which `resting` then silently filters out — invisible in both
        // directions, and it would corrupt price-time priority for every later match. Asserted
        // rather than tolerated, because there is no correct way to carry on from it.
        debug_assert!(
            position.is_some(),
            "OpenOrders lost the queue position of {} ({} {price} at {}): its ranking fields were \
             mutated while it was on the book",
            order.key.cid,
            order.side,
            resting.queued_at()
        );
        Some((key, position?))
    }

    /// Every open order with what is held against it and where it stands, in an order that
    /// [`from_entries`](Self::from_entries) rebuilds this book from exactly: the same price-time
    /// priority, the same orders held in the same arrival order, and the same deadlines.
    ///
    /// Queued orders come first, in the order they were queued, then held orders as
    /// [`held`](Self::held) lists them, then the orders that are neither, by id.
    pub fn entries(&self) -> Vec<OpenOrderEntry> {
        let mut queued = self
            .queues
            .values()
            .flat_map(|queue| queue.iter().map(|(position, cid)| (position.seq, cid)))
            .collect::<Vec<_>>();
        queued.sort_unstable_by_key(|(seq, _)| *seq);
        let queued = queued
            .into_iter()
            .map(|(_, cid)| (cid.clone(), OrderPlacement::Queued));

        let held = self.held().into_iter();
        // An order `take_held` handed out and its caller has not yet removed is between two steps
        // of one input, so a snapshot taken between inputs never sees one. Should one be listed,
        // it is listed as held, which releases it again on its instrument's next bar.
        let mut taken = self
            .unqueued
            .iter()
            .filter(|cid| {
                self.by_id.get(*cid).is_some_and(|resting| {
                    !self.held_on(&resting.order.key.instrument).contains(cid)
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        taken.sort_unstable();
        let held = held.chain(taken).map(|cid| (cid, OrderPlacement::Held));

        let mut unranked = self
            .by_id
            .iter()
            .filter(|(cid, resting)| {
                resting.order.price.is_none()
                    && !self.held_on(&resting.order.key.instrument).contains(cid)
            })
            .map(|(cid, _)| cid.clone())
            .collect::<Vec<_>>();
        unranked.sort_unstable();
        let unranked = unranked
            .into_iter()
            .map(|cid| (cid, OrderPlacement::Unranked));

        queued
            .chain(held)
            .chain(unranked)
            .filter_map(|(cid, placement)| {
                self.by_id.get(&cid).map(|resting| OpenOrderEntry {
                    resting: resting.clone(),
                    placement,
                })
            })
            .collect()
    }

    /// The book `entries` lists, as [`entries`](Self::entries) lists one.
    ///
    /// # Errors
    /// [`AlreadyResting`] if two entries share a [`ClientOrderId`].
    pub fn from_entries(
        entries: impl IntoIterator<Item = OpenOrderEntry>,
    ) -> Result<Self, AlreadyResting> {
        let mut book = Self::default();
        for OpenOrderEntry { resting, placement } in entries {
            match placement {
                OrderPlacement::Queued => book.insert(resting)?,
                OrderPlacement::Held => book.hold(resting)?,
                OrderPlacement::Unranked => book.index(resting, false)?,
            }
        }
        Ok(book)
    }
}

/// Where an open order stands in an [`OpenOrders`]: one part of an [`OpenOrderEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderPlacement {
    /// On its instrument's price-time queue, where matching reaches it.
    Queued,
    /// Held until its instrument's next bar or fresh observation: see [`OpenOrders::hold`].
    Held,
    /// Neither: an order with no price, seeded by a configured `initial_state`, which nothing
    /// matches.
    Unranked,
}

/// One open order, what is held against it, and where it stands: what [`OpenOrders::entries`]
/// lists.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct OpenOrderEntry {
    pub resting: RestingOrder,
    pub placement: OrderPlacement,
}

/// Narrows an order's state to `Open`, or `None` if it is in any other state.
pub(super) fn as_open(order: UnindexedOrder) -> Option<OpenOrder> {
    match order.state {
        crate::order::state::OrderState::Active(ActiveOrderState::Open(open)) => Some(Order {
            key: order.key,
            side: order.side,
            price: order.price,
            quantity: order.quantity,
            kind: order.kind,
            time_in_force: order.time_in_force,
            state: open,
        }),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics acceptable
mod tests {
    use super::*;
    use crate::order::{
        OrderKey, OrderKind, TimeInForce,
        id::{OrderId, StrategyId, VenueOrderId},
    };
    use rust_decimal_macros::dec;

    fn at(millis: i64) -> Timestamp {
        Timestamp::from_millisecond(millis).unwrap()
    }

    fn instrument() -> InstrumentNameExchange {
        InstrumentNameExchange::new("btc_usdt")
    }

    fn gtd(cid: &str, expiry_millis: i64) -> OpenOrder {
        let mut order = order(cid, Side::Buy, Some(dec!(100)), 1_000);
        order.time_in_force = TimeInForce::GoodTillDate {
            expiry: at(expiry_millis),
        };
        order
    }

    fn order(cid: &str, side: Side, price: Option<Decimal>, millis: i64) -> OpenOrder {
        Order {
            key: OrderKey {
                exchange: ExchangeId::BinanceSpot,
                instrument: instrument(),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new(cid),
            },
            side,
            price,
            quantity: dec!(1),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: Open {
                id: VenueOrderId::Assigned(OrderId::new(cid)),
                time_exchange: at(millis),
                filled_quantity: Decimal::ZERO,
            },
        }
    }

    /// A book holding `orders`, none of them with a reservation.
    fn book(orders: impl IntoIterator<Item = OpenOrder>) -> OpenOrders {
        let mut open = OpenOrders::default();
        for order in orders {
            open.insert(RestingOrder::new(order, None)).unwrap();
        }
        open
    }

    fn cids(orders: impl Iterator<Item = &'static OpenOrder>) -> Vec<String> {
        orders.map(|order| order.key.cid.0.to_string()).collect()
    }

    fn resting_cids(open: &OpenOrders, side: Side) -> Vec<String> {
        open.resting(&instrument(), side)
            .map(|order| order.key.cid.0.to_string())
            .collect()
    }

    /// The best bid is the highest one, and the earliest of those at the same price.
    #[test]
    fn buys_rest_highest_price_then_earliest_first() {
        let open = book([
            order("low", Side::Buy, Some(dec!(99)), 1_000),
            order("high_late", Side::Buy, Some(dec!(101)), 3_000),
            order("high_early", Side::Buy, Some(dec!(101)), 2_000),
            order("mid", Side::Buy, Some(dec!(100)), 500),
        ]);

        assert_eq!(
            resting_cids(&open, Side::Buy),
            ["high_early", "high_late", "mid", "low"],
            "price first, then arrival — not insertion order, and not the map's order"
        );
    }

    /// The best offer is the lowest one. Same rule, opposite price direction.
    #[test]
    fn sells_rest_lowest_price_then_earliest_first() {
        let open = book([
            order("high", Side::Sell, Some(dec!(101)), 1_000),
            order("low_late", Side::Sell, Some(dec!(99)), 3_000),
            order("low_early", Side::Sell, Some(dec!(99)), 2_000),
        ]);

        assert_eq!(
            resting_cids(&open, Side::Sell),
            ["low_early", "low_late", "high"]
        );
    }

    /// Two orders at one price and one instant must both survive.
    ///
    /// Without the insertion sequence in the key they compare equal, and a `BTreeMap` keeps one —
    /// an order silently vanishing from the book rather than merely being mis-ranked.
    #[test]
    fn orders_at_the_same_price_and_instant_both_rest() {
        let open = book([
            order("first", Side::Buy, Some(dec!(100)), 1_000),
            order("second", Side::Buy, Some(dec!(100)), 1_000),
        ]);

        assert_eq!(open.len(), 2);
        assert_eq!(
            resting_cids(&open, Side::Buy),
            ["first", "second"],
            "the tie is broken by insertion, which is deterministic"
        );
    }

    #[test]
    fn the_two_sides_are_separate_queues() {
        let open = book([
            order("bid", Side::Buy, Some(dec!(99)), 1_000),
            order("ask", Side::Sell, Some(dec!(101)), 1_000),
        ]);

        assert_eq!(resting_cids(&open, Side::Buy), ["bid"]);
        assert_eq!(resting_cids(&open, Side::Sell), ["ask"]);
    }

    #[test]
    fn a_removed_order_leaves_the_queue() {
        let mut open = book([
            order("a", Side::Buy, Some(dec!(100)), 1_000),
            order("b", Side::Buy, Some(dec!(99)), 1_000),
        ]);

        let removed = open.remove(&ClientOrderId::new("a")).expect("a is open");
        assert_eq!(removed.order.key.cid, ClientOrderId::new("a"));

        assert_eq!(resting_cids(&open, Side::Buy), ["b"]);
        assert_eq!(open.len(), 1);
        assert!(open.get(&ClientOrderId::new("a")).is_none());
        assert!(open.remove(&ClientOrderId::new("a")).is_none());
    }

    /// Removing every order must leave nothing behind for the next one to trip over.
    #[test]
    fn emptying_the_book_empties_the_queues() {
        let mut open = book([
            order("a", Side::Buy, Some(dec!(100)), 1_000),
            order("b", Side::Buy, Some(dec!(99)), 2_000),
        ]);

        open.remove(&ClientOrderId::new("a"));
        open.remove(&ClientOrderId::new("b"));

        assert!(open.is_empty());
        assert!(resting_cids(&open, Side::Buy).is_empty());

        open.insert(RestingOrder::new(
            order("c", Side::Buy, Some(dec!(98)), 3_000),
            None,
        ))
        .unwrap();
        assert_eq!(resting_cids(&open, Side::Buy), ["c"]);
    }

    /// A second order under a resting id is refused, handed back whole with its reservation, and
    /// the order already resting keeps its place.
    #[test]
    fn a_second_order_under_a_resting_id_is_refused_and_the_first_keeps_its_place() {
        let mut open = book([
            order("taken", Side::Buy, Some(dec!(100)), 1_000),
            order("other", Side::Buy, Some(dec!(99)), 1_000),
        ]);
        let held = Reservation {
            asset: AssetNameExchange::new("usdt"),
            amount: dec!(98),
            borrowed: Decimal::ZERO,
            excess_borrowed: Decimal::ZERO,
            effect: MarginEffect::NoSideEffect,
            unreported_interest: Vec::new(),
            located: None,
        };

        let Err(AlreadyResting(refused)) = open.insert(RestingOrder::new(
            order("taken", Side::Buy, Some(dec!(98)), 2_000),
            Some(held.clone()),
        )) else {
            panic!("an id already resting is refused");
        };

        assert_eq!(
            refused.order.price,
            Some(dec!(98)),
            "the refused order comes back"
        );
        assert_eq!(
            refused.reservation,
            Some(held),
            "and so does what the caller may already hold against it"
        );
        assert_eq!(open.len(), 2, "nothing was added");
        assert_eq!(
            open.get(&ClientOrderId::new("taken"))
                .map(|order| order.price),
            Some(Some(dec!(100))),
            "the resting order is the one still held"
        );
        assert_eq!(
            resting_cids(&open, Side::Buy),
            ["taken", "other"],
            "at its own price and place, appearing exactly once"
        );
    }

    /// An order with no limit price is held but cannot be matched.
    #[test]
    fn an_order_without_a_price_is_held_but_never_rests() {
        let open = book([
            order("priceless", Side::Buy, None, 1_000),
            order("priced", Side::Buy, Some(dec!(100)), 1_000),
        ]);

        assert_eq!(open.len(), 2, "a snapshot must still report it");
        assert!(open.get(&ClientOrderId::new("priceless")).is_some());
        assert_eq!(
            resting_cids(&open, Side::Buy),
            ["priced"],
            "an order with no price to wait at has nothing to wait for"
        );
    }

    /// Only orders that carry a deadline are indexed for the sweep, and only once reached.
    #[test]
    fn only_orders_past_their_deadline_are_swept() {
        let open = book([
            order("no_deadline", Side::Buy, Some(dec!(100)), 1_000),
            gtd("due", 5_000),
            gtd("later", 9_000),
        ]);

        assert!(
            open.expired_as_of(at(4_999)).is_empty(),
            "nothing is due before the earliest deadline"
        );
        assert_eq!(
            open.expired_as_of(at(5_000)),
            [ClientOrderId::new("due")],
            "a deadline is reached at its instant, not after it"
        );
        assert_eq!(
            open.expired_as_of(at(9_999)),
            [ClientOrderId::new("due"), ClientOrderId::new("later")],
            "earliest deadline first, and an order without one is never swept"
        );
    }

    /// Two orders sharing one deadline are both swept, in a reproducible order.
    ///
    /// Without the id in the key they compare equal and a `BTreeSet` keeps one — an order silently
    /// outliving its own deadline.
    #[test]
    fn orders_sharing_a_deadline_are_both_swept_in_id_order() {
        let open = book([gtd("b", 5_000), gtd("a", 5_000)]);

        assert_eq!(
            open.expired_as_of(at(5_000)),
            [ClientOrderId::new("a"), ClientOrderId::new("b")],
            "the tie is broken by id, which does not depend on map iteration"
        );
    }

    /// An order that leaves the book takes its deadline with it, whichever way it left.
    #[test]
    fn a_removed_order_is_no_longer_swept() {
        let mut open = book([gtd("gone", 5_000), gtd("stays", 5_000)]);

        open.remove(&ClientOrderId::new("gone"));

        assert_eq!(
            open.expired_as_of(at(5_000)),
            [ClientOrderId::new("stays")],
            "a deadline that outlived its order would retire an order twice"
        );
    }

    /// A refused order brings no deadline of its own, and the resting order keeps its own.
    #[test]
    fn a_refused_order_leaves_the_resting_ones_deadline() {
        let mut open = book([gtd("taken", 5_000)]);

        assert!(
            open.insert(RestingOrder::new(gtd("taken", 9_000), None))
                .is_err()
        );

        assert_eq!(
            open.expired_as_of(at(9_000)),
            [ClientOrderId::new("taken")],
            "the resting order's deadline, once: the refused one's never reached the index"
        );
        assert_eq!(open.expired_as_of(at(5_000)), [ClientOrderId::new("taken")]);
    }

    /// An id is free again once its order has left the book, and the next order under it brings
    /// its own deadline.
    #[test]
    fn an_id_is_free_again_once_its_order_leaves_the_book() {
        let mut open = book([gtd("reused", 5_000)]);
        open.remove(&ClientOrderId::new("reused")).unwrap();

        open.insert(RestingOrder::new(
            order("reused", Side::Buy, Some(dec!(100)), 6_000),
            None,
        ))
        .unwrap();

        assert!(
            open.expired_as_of(at(9_000)).is_empty(),
            "the first order's deadline left with it"
        );
        assert_eq!(resting_cids(&open, Side::Buy), ["reused"]);
    }

    #[test]
    fn iter_reports_every_open_order() {
        let open = book([
            order("a", Side::Buy, Some(dec!(100)), 1_000),
            order("b", Side::Sell, Some(dec!(101)), 1_000),
            order("c", Side::Buy, None, 1_000),
        ]);

        let mut all = cids(Vec::leak(open.iter().cloned().collect::<Vec<_>>()).iter());
        all.sort();
        assert_eq!(all, ["a", "b", "c"]);
    }

    fn market(cid: &str, instrument: &str, millis: i64) -> OpenOrder {
        let mut order = order(cid, Side::Buy, None, millis);
        order.key.instrument = InstrumentNameExchange::new(instrument);
        order.kind = OrderKind::Market;
        order
    }

    fn ids(cids: Vec<ClientOrderId>) -> Vec<String> {
        cids.into_iter().map(|cid| cid.0.to_string()).collect()
    }

    /// A book rebuilt from its entries ranks, holds and retires its orders exactly as the original:
    /// two bids at one price and instant keep the order they were queued in, held orders keep their
    /// arrival order and stay off the queues, and an unpriced seeded order stays unranked.
    #[test]
    fn a_book_rebuilt_from_its_entries_is_the_same_book() {
        let mut open = OpenOrders::default();
        // Queued in this order at one price and instant, so only the insertion sequence ranks them.
        open.insert(RestingOrder::new(
            order("second_cid", Side::Buy, Some(dec!(100)), 1_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(
            order("first_cid", Side::Buy, Some(dec!(100)), 1_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(
            order("best", Side::Buy, Some(dec!(101)), 2_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(gtd("deadline", 5_000), None))
            .unwrap();
        open.insert(RestingOrder::new(
            order("ask", Side::Sell, Some(dec!(105)), 1_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(
            order("unpriced", Side::Buy, None, 1_000),
            None,
        ))
        .unwrap();
        open.hold(RestingOrder::new(market("held_2", "btc_usdt", 3_000), None))
            .unwrap();
        open.hold(RestingOrder::new(market("held_1", "eth_usdt", 4_000), None))
            .unwrap();
        let mut held_limit = order("held_limit", Side::Sell, Some(dec!(104)), 4_500);
        held_limit.key.instrument = instrument();
        open.hold(RestingOrder::new(held_limit, None)).unwrap();
        // Amended to the best price at the best order's instant, behind it by insertion alone.
        open.insert(RestingOrder::new(
            order("amended", Side::Buy, Some(dec!(99)), 500),
            None,
        ))
        .unwrap();
        open.amend(
            order("amended", Side::Buy, Some(dec!(101)), 2_000),
            None,
            Rank::Lost,
        )
        .unwrap();

        let entries = open.entries();
        let rebuilt = OpenOrders::from_entries(entries.clone()).unwrap();

        assert_eq!(rebuilt.entries(), entries);
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(resting_cids(&rebuilt, side), resting_cids(&open, side));
        }
        assert_eq!(
            resting_cids(&rebuilt, Side::Buy),
            ["best", "amended", "second_cid", "first_cid", "deadline"]
        );
        assert_eq!(ids(rebuilt.held()), ids(open.held()));
        assert_eq!(ids(rebuilt.held()), ["held_2", "held_limit", "held_1"]);
        assert_eq!(rebuilt.next_expiry(), Some(at(5_000)));
        assert_eq!(rebuilt.len(), open.len());
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry.placement == OrderPlacement::Unranked)
                .map(|entry| entry.resting.order.key.cid.0.as_str())
                .collect::<Vec<_>>(),
            ["unpriced"]
        );
    }

    /// The quantity, reservation and state of the order queued under `cid`.
    fn amended_fields(open: &OpenOrders, cid: &str) -> (Decimal, Option<Reservation>, Open) {
        let resting = open.resting_order(&ClientOrderId::new(cid)).unwrap();
        (
            resting.order.quantity,
            resting.reservation.clone(),
            resting.order.state.clone(),
        )
    }

    fn reservation(amount: Decimal) -> Reservation {
        Reservation {
            asset: AssetNameExchange::new("usdt"),
            amount,
            borrowed: Decimal::ZERO,
            excess_borrowed: Decimal::ZERO,
            effect: MarginEffect::NoSideEffect,
            unreported_interest: Vec::new(),
            located: None,
        }
    }

    /// `cid`'s state having filled `filled` of it, as the venue stamps it at `millis`.
    fn filled_state(cid: &str, filled: Decimal, millis: i64) -> Open {
        Open {
            id: VenueOrderId::Assigned(OrderId::new(cid)),
            time_exchange: at(millis),
            filled_quantity: filled,
        }
    }

    /// A part-filled order keeps the place it joined its queue in, ahead of an order that joined
    /// after it, through further partial fills, the book's entries and a save and restore: the
    /// stamp moves with each fill, the place does not.
    #[test]
    fn a_part_filled_order_keeps_its_place_through_fills_and_a_restore() {
        let mut open = book([
            order("first", Side::Buy, Some(dec!(100)), 1_000),
            order("second", Side::Buy, Some(dec!(100)), 2_000),
        ]);
        let first = ClientOrderId::new("first");

        open.record_partial_fill(
            &first,
            filled_state("first", dec!(0.25), 3_000),
            Some(reservation(dec!(75))),
        );

        let resting = open.resting_order(&first).unwrap();
        assert_eq!(resting.order.state.filled_quantity, dec!(0.25));
        assert_eq!(resting.order.state.time_exchange, at(3_000));
        assert_eq!(resting.reservation, Some(reservation(dec!(75))));
        assert_eq!(resting.kept_place_since, Some(at(1_000)));
        assert_eq!(resting.queued_at(), at(1_000));
        assert_eq!(resting_cids(&open, Side::Buy), ["first", "second"]);

        // A second part keeps the first place, not the first part's stamp.
        open.record_partial_fill(&first, filled_state("first", dec!(0.5), 4_000), None);
        let resting = open.resting_order(&first).unwrap();
        assert_eq!(resting.kept_place_since, Some(at(1_000)));
        assert_eq!(resting.reservation, None);
        assert_eq!(resting_cids(&open, Side::Buy), ["first", "second"]);

        let saved = serde_json::to_string(&open.entries()).unwrap();
        let restored =
            OpenOrders::from_entries(serde_json::from_str::<Vec<OpenOrderEntry>>(&saved).unwrap())
                .unwrap();
        assert_eq!(resting_cids(&restored, Side::Buy), ["first", "second"]);
        let resting = restored.resting_order(&first).unwrap();
        assert_eq!(resting.order.state.filled_quantity, dec!(0.5));
        assert_eq!(resting.queued_at(), at(1_000));
    }

    /// A part stamped at the instant its order joined needs no place kept: it is where it joined.
    #[test]
    fn a_part_filled_at_the_instant_the_order_joined_keeps_no_place() {
        let mut open = book([order("first", Side::Buy, Some(dec!(100)), 1_000)]);
        let first = ClientOrderId::new("first");

        open.record_partial_fill(&first, filled_state("first", dec!(0.5), 1_000), None);

        assert_eq!(open.resting_order(&first).unwrap().kept_place_since, None);
    }

    #[test]
    #[should_panic(expected = "which is not queued")]
    fn a_partial_fill_of_an_order_that_is_not_queued_is_a_bug() {
        let mut open = book([order("first", Side::Buy, Some(dec!(100)), 1_000)]);

        open.record_partial_fill(
            &ClientOrderId::new("absent"),
            filled_state("absent", dec!(0.5), 2_000),
            None,
        );
    }

    #[test]
    #[should_panic(expected = "which is not a partial fill")]
    fn a_partial_fill_that_fills_the_whole_order_is_a_bug() {
        let mut open = book([order("first", Side::Buy, Some(dec!(100)), 1_000)]);

        open.record_partial_fill(
            &ClientOrderId::new("first"),
            filled_state("first", dec!(1), 2_000),
            None,
        );
    }

    #[test]
    #[should_panic(expected = "which is not a partial fill")]
    fn a_partial_fill_that_fills_no_more_than_before_is_a_bug() {
        let mut open = book([order("first", Side::Buy, Some(dec!(100)), 1_000)]);
        let first = ClientOrderId::new("first");
        open.record_partial_fill(&first, filled_state("first", dec!(0.5), 2_000), None);

        open.record_partial_fill(&first, filled_state("first", dec!(0.5), 3_000), None);
    }

    #[test]
    fn an_amend_that_keeps_its_rank_keeps_its_place_and_replaces_the_order() {
        let mut open = book([
            order("first", Side::Buy, Some(dec!(100)), 1_000),
            order("second", Side::Buy, Some(dec!(100)), 1_000),
        ]);
        let mut smaller = order("first", Side::Buy, Some(dec!(100)), 1_000);
        smaller.quantity = dec!(0.5);
        smaller.state.id = VenueOrderId::Assigned(OrderId::new("renamed"));

        let replaced = open
            .amend(smaller.clone(), Some(reservation(dec!(50))), Rank::Kept)
            .unwrap();

        assert_eq!(
            replaced.order,
            order("first", Side::Buy, Some(dec!(100)), 1_000)
        );
        assert_eq!(replaced.reservation, None);
        assert_eq!(resting_cids(&open, Side::Buy), ["first", "second"]);
        assert_eq!(
            amended_fields(&open, "first"),
            (dec!(0.5), Some(reservation(dec!(50))), smaller.state)
        );
        assert_eq!(open.len(), 2);
    }

    /// An amend that keeps its place but is stamped later still ranks where it joined the queue,
    /// ahead of an order that joined after it and before the amend, and keeps that place through
    /// its book's entries. Removing it then takes it off the queue.
    #[test]
    fn a_kept_place_outlives_a_later_stamp_and_the_books_entries() {
        let mut open = book([
            order("first", Side::Buy, Some(dec!(100)), 1_000),
            order("second", Side::Buy, Some(dec!(100)), 2_000),
        ]);
        let mut stamped = order("first", Side::Buy, Some(dec!(100)), 3_000);
        stamped.quantity = dec!(0.5);

        open.amend(stamped.clone(), None, Rank::Kept).unwrap();

        assert_eq!(resting_cids(&open, Side::Buy), ["first", "second"]);
        let first = open.resting_order(&ClientOrderId::new("first")).unwrap();
        assert_eq!(first.order.state.time_exchange, at(3_000));
        assert_eq!(first.kept_place_since, Some(at(1_000)));
        assert_eq!(first.queued_at(), at(1_000));

        let mut rebuilt = OpenOrders::from_entries(open.entries()).unwrap();
        assert_eq!(resting_cids(&rebuilt, Side::Buy), ["first", "second"]);
        // Serialised and read back, as a saved venue is, the place is kept too.
        let saved = serde_json::to_string(&open.entries()).unwrap();
        let restored =
            OpenOrders::from_entries(serde_json::from_str::<Vec<OpenOrderEntry>>(&saved).unwrap())
                .unwrap();
        assert_eq!(resting_cids(&restored, Side::Buy), ["first", "second"]);

        // A second kept amend keeps the first place, not the first amend's stamp.
        let mut again = stamped;
        again.quantity = dec!(0.25);
        again.state.time_exchange = at(4_000);
        rebuilt.amend(again, None, Rank::Kept).unwrap();
        let first = rebuilt.resting_order(&ClientOrderId::new("first")).unwrap();
        assert_eq!(first.kept_place_since, Some(at(1_000)));

        rebuilt.remove(&ClientOrderId::new("first")).unwrap();
        assert_eq!(resting_cids(&rebuilt, Side::Buy), ["second"]);
    }

    /// An amend that loses its place forgets the one it kept before: it joins its queue at its
    /// new stamp.
    #[test]
    fn an_amend_that_loses_its_rank_forgets_a_kept_place() {
        let mut open = book([
            order("first", Side::Buy, Some(dec!(100)), 1_000),
            order("second", Side::Buy, Some(dec!(100)), 2_000),
        ]);
        let mut kept = order("first", Side::Buy, Some(dec!(100)), 3_000);
        kept.quantity = dec!(0.5);
        open.amend(kept, None, Rank::Kept).unwrap();

        open.amend(
            order("first", Side::Buy, Some(dec!(100)), 4_000),
            None,
            Rank::Lost,
        )
        .unwrap();

        let first = open.resting_order(&ClientOrderId::new("first")).unwrap();
        assert_eq!(first.kept_place_since, None);
        assert_eq!(resting_cids(&open, Side::Buy), ["second", "first"]);
        open.remove(&ClientOrderId::new("first")).unwrap();
        assert_eq!(resting_cids(&open, Side::Buy), ["second"]);
    }

    #[test]
    fn an_amend_that_loses_its_rank_goes_behind_its_new_price() {
        let mut open = book([
            order("moved", Side::Buy, Some(dec!(101)), 1_000),
            order("waiting", Side::Buy, Some(dec!(100)), 2_000),
            order("later", Side::Buy, Some(dec!(99)), 2_000),
        ]);

        open.amend(
            order("moved", Side::Buy, Some(dec!(100)), 2_000),
            None,
            Rank::Lost,
        )
        .unwrap();

        assert_eq!(
            resting_cids(&open, Side::Buy),
            ["waiting", "moved", "later"]
        );
        assert_eq!(open.len(), 3);
        // Taken off its old place, so cancelling it leaves nothing queued behind.
        open.remove(&ClientOrderId::new("moved")).unwrap();
        assert_eq!(resting_cids(&open, Side::Buy), ["waiting", "later"]);
    }

    #[test]
    fn an_amend_of_an_order_not_queued_is_refused_and_nothing_changes() {
        let mut open = book([order("queued", Side::Buy, Some(dec!(100)), 1_000)]);
        open.hold(RestingOrder::new(
            order("held", Side::Buy, Some(dec!(99)), 1_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(
            order("unpriced", Side::Buy, None, 1_000),
            None,
        ))
        .unwrap();

        for cid in ["missing", "held", "unpriced"] {
            let amended = order(cid, Side::Buy, Some(dec!(98)), 2_000);
            let Err(NotQueued(refused)) =
                open.amend(amended.clone(), Some(reservation(dec!(1))), Rank::Lost)
            else {
                panic!("{cid} is not queued");
            };
            assert_eq!(refused.order, amended);
            assert_eq!(refused.reservation, Some(reservation(dec!(1))));
        }
        assert_eq!(resting_cids(&open, Side::Buy), ["queued"]);
        assert_eq!(ids(open.held()), ["held"]);
        assert_eq!(open.len(), 3);
        assert!(open.is_queued(&ClientOrderId::new("queued")));
        assert!(!open.is_queued(&ClientOrderId::new("held")));
        assert!(!open.is_queued(&ClientOrderId::new("unpriced")));
        assert!(!open.is_queued(&ClientOrderId::new("missing")));
    }

    #[test]
    fn a_book_whose_entries_repeat_an_id_is_refused() {
        let entry = OpenOrderEntry {
            resting: RestingOrder::new(order("twice", Side::Buy, Some(dec!(100)), 1_000), None),
            placement: OrderPlacement::Queued,
        };
        let refused = OpenOrders::from_entries([entry.clone(), entry]).unwrap_err();
        assert_eq!(refused.0.order.key.cid, ClientOrderId::new("twice"));
    }

    #[test]
    fn held_orders_are_handed_out_once_per_instrument_in_arrival_order() {
        let mut open = OpenOrders::default();
        for order in [
            market("b1", "eth_usdt", 1_000),
            market("a1", "btc_usdt", 2_000),
            market("b2", "eth_usdt", 3_000),
        ] {
            open.hold(RestingOrder::new(order, None)).unwrap();
        }

        assert!(open.holds(&InstrumentNameExchange::new("eth_usdt")));
        assert_eq!(
            ids(open.held()),
            ["a1", "b1", "b2"],
            "by instrument, then earliest arrival first"
        );
        assert_eq!(open.len(), 3, "a snapshot reports what is held");
        assert!(
            resting_cids(&open, Side::Buy).is_empty(),
            "and matching never reaches it"
        );

        let eth = InstrumentNameExchange::new("eth_usdt");
        assert_eq!(ids(open.take_held(&eth)), ["b1", "b2"]);
        assert!(!open.holds(&eth));
        assert!(open.take_held(&eth).is_empty(), "handed out once");
        assert_eq!(open.len(), 3, "still in the map until removed");
    }

    /// A deadline is reached at its instant, so an order held until then is not held past it.
    #[test]
    fn an_order_is_held_past_an_instant_only_if_it_still_works_after_it() {
        let mut open = OpenOrders::default();
        assert!(!open.holds_past(&instrument(), at(0)), "none held");

        let mut due = gtd("due", 5_000);
        due.price = None;
        open.hold(RestingOrder::new(due, None)).unwrap();
        assert!(open.holds_past(&instrument(), at(4_999)));
        assert!(!open.holds_past(&instrument(), at(5_000)));
        let other = InstrumentNameExchange::new("eth_usdt");
        assert!(!open.holds_past(&other, at(4_999)));

        let without_deadline = order("no_deadline", Side::Buy, None, 1_000);
        open.hold(RestingOrder::new(without_deadline, None))
            .unwrap();
        assert!(open.holds_past(&instrument(), at(5_000)));
    }

    #[test]
    fn removing_a_held_order_stops_it_being_held() {
        let mut open = OpenOrders::default();
        open.hold(RestingOrder::new(market("gone", "btc_usdt", 1_000), None))
            .unwrap();
        open.hold(RestingOrder::new(market("kept", "btc_usdt", 2_000), None))
            .unwrap();

        assert!(open.remove(&ClientOrderId::new("gone")).is_some());
        assert_eq!(ids(open.held()), ["kept"]);

        assert!(open.remove(&ClientOrderId::new("kept")).is_some());
        assert!(
            !open.holds(&InstrumentNameExchange::new("btc_usdt")),
            "an instrument with nothing left held holds nothing"
        );
    }

    #[test]
    fn a_held_order_under_a_resting_id_is_refused_and_nothing_changes() {
        let mut open = book([order("taken", Side::Buy, Some(dec!(100)), 1_000)]);

        let refused = open.hold(RestingOrder::new(market("taken", "btc_usdt", 2_000), None));

        assert!(refused.is_err());
        assert!(open.held().is_empty());
        assert_eq!(resting_cids(&open, Side::Buy), ["taken"]);
    }

    #[test]
    fn a_held_limit_order_stays_off_the_queues_until_it_is_removed_and_booked_again() {
        let mut open = OpenOrders::default();
        let limit = order("limit", Side::Buy, Some(dec!(100)), 1_000);
        open.hold(RestingOrder::new(limit.clone(), None)).unwrap();

        assert!(open.holds(&instrument()));
        assert!(
            resting_cids(&open, Side::Buy).is_empty(),
            "held with its price, but never matched"
        );

        assert_eq!(ids(open.take_held(&instrument())), ["limit"]);
        assert!(
            resting_cids(&open, Side::Buy).is_empty(),
            "handed out, it is still off the queues"
        );
        assert!(open.remove(&ClientOrderId::new("limit")).is_some());

        open.insert(RestingOrder::new(limit, None)).unwrap();
        assert_eq!(resting_cids(&open, Side::Buy), ["limit"]);
        assert!(open.remove(&ClientOrderId::new("limit")).is_some());
        assert!(open.is_empty());
    }

    #[test]
    fn a_held_limit_order_cancelled_before_its_release_leaves_nothing_behind() {
        let mut open = book([order("resting", Side::Buy, Some(dec!(100)), 1_000)]);
        open.hold(RestingOrder::new(
            order("held", Side::Buy, Some(dec!(100)), 2_000),
            None,
        ))
        .unwrap();

        assert!(open.remove(&ClientOrderId::new("held")).is_some());

        assert!(!open.holds(&instrument()));
        assert_eq!(resting_cids(&open, Side::Buy), ["resting"]);
    }

    /// Resolving gives a deadline only to an order that has none, in client order id order, and
    /// indexes it for the sweep; an order that already expires of its own accord is not asked.
    #[test]
    fn resolving_deadlines_asks_only_orders_without_one_and_indexes_what_it_gives() {
        let mut open = OpenOrders::default();
        open.insert(RestingOrder::new(gtd("dated", 5_000), None))
            .unwrap();
        open.insert(
            RestingOrder::new(order("own", Side::Buy, Some(dec!(99)), 1_000), None)
                .with_deadline(Some(at(7_000))),
        )
        .unwrap();
        open.insert(RestingOrder::new(
            order("b", Side::Buy, Some(dec!(98)), 1_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(
            order("a", Side::Buy, Some(dec!(97)), 1_000),
            None,
        ))
        .unwrap();

        let mut asked = Vec::new();
        open.resolve_deadlines(|order| {
            asked.push(order.key.cid.0.to_string());
            Ok::<_, ()>((order.key.cid.0 == "b").then_some(at(3_000)))
        })
        .unwrap();

        assert_eq!(asked, ["a", "b"]);
        assert_eq!(open.next_expiry(), Some(at(3_000)));
        assert_eq!(
            open.expired_as_of(at(7_000))
                .iter()
                .map(|cid| cid.0.to_string())
                .collect::<Vec<_>>(),
            ["b", "dated", "own"]
        );
        assert_eq!(
            open.resting_order(&ClientOrderId::new("a"))
                .unwrap()
                .deadline,
            None
        );

        // Removing an order takes its own deadline out of the sweep too.
        let _ = open.remove(&ClientOrderId::new("b"));
        let _ = open.remove(&ClientOrderId::new("own"));
        assert_eq!(open.next_expiry(), Some(at(5_000)));
    }

    #[test]
    fn resolving_deadlines_stops_at_the_first_error() {
        let mut open = OpenOrders::default();
        open.insert(RestingOrder::new(
            order("a", Side::Buy, Some(dec!(97)), 1_000),
            None,
        ))
        .unwrap();
        open.insert(RestingOrder::new(
            order("b", Side::Buy, Some(dec!(98)), 1_000),
            None,
        ))
        .unwrap();

        let result = open.resolve_deadlines(|order| {
            if order.key.cid.0 == "a" {
                Err("a")
            } else {
                Ok(Some(at(3_000)))
            }
        });

        assert_eq!(result, Err("a"));
        assert_eq!(open.next_expiry(), None, "b is never asked");
    }

    /// A resting order written before it had a deadline of its own reads back with none, and
    /// one with no deadline is written without the field, so a snapshot holding no day order
    /// keeps its earlier shape.
    #[test]
    fn a_resting_order_without_a_deadline_field_reads_back_with_none() {
        let plain = RestingOrder::new(order("a", Side::Buy, Some(dec!(97)), 1_000), None);
        let json = serde_json::to_value(&plain).unwrap();
        assert_eq!(
            json.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["order", "reservation"]
        );
        assert_eq!(serde_json::from_value::<RestingOrder>(json).unwrap(), plain);

        let dated = plain.with_deadline(Some(at(3_000)));
        let json = serde_json::to_string(&dated).unwrap();
        assert_eq!(serde_json::from_str::<RestingOrder>(&json).unwrap(), dated);
    }
}
