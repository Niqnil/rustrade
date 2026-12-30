use crate::{
    UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance, MarginDetails},
    error::OrderError,
    exchange::mock::orders::{
        AlreadyResting, NotQueued, OpenOrder, OpenOrderEntry, OpenOrders, Rank, Reservation,
        RestingOrder, as_open,
    },
    margin::MarginEffect,
    order::{
        Order, UnindexedInactiveOrder,
        id::ClientOrderId,
        report::OrderReport,
        state::{Cancelled, Expired, Filled, InactiveOrderState, Open, OrderState},
    },
    trade::Trade,
};
use fnv::FnvHashMap;
use itertools::Itertools;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::name::AssetNameExchange, exchange::ExchangeId, instrument::name::InstrumentNameExchange,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// An order the venue accepted and later refused, its state the error it was refused with: see
/// [`AccountState::ack_refused`].
pub type RefusedOrder = Order<
    ExchangeId,
    InstrumentNameExchange,
    OrderError<AssetNameExchange, InstrumentNameExchange>,
>;

#[derive(Debug)]
pub struct AccountState {
    balances: FnvHashMap<AssetNameExchange, AssetBalance<AssetNameExchange>>,
    orders_open: OpenOrders,
    orders_cancelled:
        FnvHashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, Cancelled>>,
    /// Orders that filled, kept so a cancel arriving after one can say *why* it failed, and so an
    /// order-state lookup can report how it ended.
    ///
    /// Whole orders, like `orders_cancelled`: the fill's total and average price are not
    /// recoverable from [`trades`](Self::trades) alone, which records each cross separately. Grows
    /// with the run, like `trades` and `orders_cancelled` — a simulated venue's ledgers are bounded
    /// by the dataset, not reaped.
    orders_filled: FnvHashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, Filled>>,
    /// Orders retired by their own deadline, kept so they reach a later account snapshot and so a
    /// cancel arriving after one can say *why* it failed.
    ///
    /// Whole orders rather than ids alone, unlike [`orders_filled`](Self::orders_filled): nothing
    /// else records an expiry, so a snapshot has no other source for it — whereas a fill is already
    /// in [`trades`](Self::trades). Grows with the run, like `trades` and `orders_cancelled`.
    orders_expired: FnvHashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, Expired>>,
    /// Orders the venue accepted, held, and then refused on release for breaking an order rule,
    /// each with the error it was refused with, kept so an order-state lookup can report how it
    /// ended. Grows with the run, like `orders_cancelled`.
    orders_refused: FnvHashMap<ClientOrderId, RefusedOrder>,
    trades: Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    /// Whether this is a margin account, which reports every balance's loan, or a cash account,
    /// which reports none and borrows nothing. Set by [`enable_margin`](Self::enable_margin).
    margin: bool,
    /// Counts each time an asset's principal opened from zero or was repaid to zero. Read through
    /// [`loans_changed`](Self::loans_changed).
    loans_changed: u64,
}

impl AccountState {
    pub fn new(
        balances: FnvHashMap<AssetNameExchange, AssetBalance<AssetNameExchange>>,
        orders_open: OpenOrders,
        orders_cancelled: FnvHashMap<
            ClientOrderId,
            Order<ExchangeId, InstrumentNameExchange, Cancelled>,
        >,
        trades: Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    ) -> Self {
        Self {
            balances,
            orders_open,
            orders_cancelled,
            orders_filled: FnvHashMap::default(),
            orders_expired: FnvHashMap::default(),
            orders_refused: FnvHashMap::default(),
            trades,
            margin: false,
            loans_changed: 0,
        }
    }

    /// Makes this a margin account: every balance reports its loan, and an order whose
    /// [`MarginEffect`] says so borrows what an arrival lacks or repays loans from what it
    /// receives — see [`SpotMarginConfig`](crate::margin::SpotMarginConfig).
    ///
    /// A balance that already reports a loan, as one seeded from a live margin account does, keeps
    /// it; every other balance starts owing nothing.
    pub fn enable_margin(&mut self) {
        self.margin = true;
        for balance in self.balances.values_mut() {
            balance
                .balance
                .margin
                .get_or_insert_with(MarginDetails::default);
        }
    }

    /// The free balance of `asset`, zero for an asset the account has never held.
    pub fn free(&self, asset: &AssetNameExchange) -> Decimal {
        self.balances
            .get(asset)
            .map_or(Decimal::ZERO, |balance| balance.balance.free)
    }

    /// What this account owes of `asset`, principal plus interest, zero for an asset it has never
    /// held or owes nothing in.
    pub fn owed(&self, asset: &AssetNameExchange) -> Decimal {
        self.balances
            .get(asset)
            .and_then(|balance| balance.balance.margin)
            .map_or(Decimal::ZERO, |margin| margin.owed())
    }

    /// The principal this account owes of `asset`, without interest, zero for an asset it has never
    /// held or borrowed.
    pub fn borrowed(&self, asset: &AssetNameExchange) -> Decimal {
        self.balances
            .get(asset)
            .and_then(|balance| balance.balance.margin)
            .map_or(Decimal::ZERO, |margin| margin.borrowed)
    }

    /// How much of `asset` this account is short: the principal owed less what it holds, held
    /// orders' share included, and never below zero. What a resting sell borrowed is held until it
    /// fills, so it is not short yet.
    pub fn short(&self, asset: &AssetNameExchange) -> Decimal {
        self.balances
            .get(asset)
            .and_then(|balance| Some((balance.balance.margin?.borrowed, balance.balance.total)))
            .map_or(Decimal::ZERO, |(borrowed, total)| {
                (borrowed - total).max(Decimal::ZERO)
            })
    }

    /// What a borrow cap of `cap` leaves to lend of `asset`, once what this account already owes
    /// of it, principal plus interest, is counted. Never negative: a debt past the cap leaves zero.
    pub fn cap_room(&self, asset: &AssetNameExchange, cap: Decimal) -> Decimal {
        (cap - self.owed(asset)).max(Decimal::ZERO)
    }

    /// Each asset this account owes principal in, with the principal owed.
    pub fn loans(&self) -> impl Iterator<Item = (&AssetNameExchange, Decimal)> + '_ {
        self.balances.iter().filter_map(|(asset, balance)| {
            let borrowed = balance.balance.margin?.borrowed;
            (borrowed > Decimal::ZERO).then_some((asset, borrowed))
        })
    }

    /// A count that changes whenever the set of assets in [`loans`](Self::loans) may have: each
    /// time an asset's principal opens from zero or is repaid to zero.
    ///
    /// For a caller that caches something derived from that set, such as when interest next falls
    /// due, and would otherwise recompute it after every operation.
    pub fn loans_changed(&self) -> u64 {
        self.loans_changed
    }

    /// Adds `interest` to the interest `asset`'s loan owes, leaving `total` and `free` as they
    /// are: interest is owed to the lender, and repaid before principal.
    ///
    /// # Panics
    /// Panics if `asset` has no balance — see [`reserve`](Self::reserve). A loan opens its
    /// balance, so an asset with a loan to charge always has one.
    pub fn charge_interest(
        &mut self,
        asset: &AssetNameExchange,
        interest: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let balance = self.balance_expect(asset);
        balance
            .balance
            .margin
            .get_or_insert_with(MarginDetails::default)
            .interest += interest;
        balance.time_exchange = time_exchange;

        balance.clone()
    }

    /// This account's open orders, indexed for lookup and ordered for matching.
    pub fn orders(&self) -> &OpenOrders {
        &self.orders_open
    }

    /// Takes the order resting under `cid` off the book, with whatever is held against it.
    ///
    /// The caller records how it ended, with [`ack_cancelled`](Self::ack_cancelled),
    /// [`ack_filled`](Self::ack_filled) or [`ack_expired`](Self::ack_expired). Booking is only
    /// through [`book`](Self::book), which keeps an id in at most one place. The caller also
    /// reports the reservation's [`unreported_interest`](Reservation::unreported_interest), or
    /// carries it into the order's next reservation: dropped, that charge is never reported.
    pub fn remove_order(&mut self, cid: &ClientOrderId) -> Option<RestingOrder> {
        self.orders_open.remove(cid)
    }

    /// Replaces the order queued under `order`'s [`ClientOrderId`] with `order`, the same order
    /// amended, holding `reservation`: see [`OpenOrders::amend`]. Returns the order it replaced,
    /// with what was held against it.
    ///
    /// The caller has already committed `reservation` in place of the replaced one's, and
    /// reported the replaced reservation's
    /// [`unreported_interest`](Reservation::unreported_interest) or carried it into
    /// `reservation`: dropped, that charge is never reported.
    ///
    /// # Errors
    /// [`NotQueued`], as [`OpenOrders::amend`], leaving the book exactly as it was.
    pub fn amend_order(
        &mut self,
        order: OpenOrder,
        reservation: Option<Reservation>,
        rank: Rank,
    ) -> Result<RestingOrder, NotQueued> {
        self.orders_open.amend(order, reservation, rank)
    }

    /// [`amend_order`](Self::amend_order) for the order queued under `from`, moving it to
    /// `order`'s [`ClientOrderId`]: see [`OpenOrders::amend_renaming`]. Forgets how an earlier
    /// order under the new id ended, as [`book`](Self::book) does.
    ///
    /// # Errors
    /// [`NotQueued`], as [`OpenOrders::amend_renaming`], leaving the book exactly as it was.
    ///
    /// # Panics
    /// As [`OpenOrders::amend_renaming`].
    pub fn amend_order_renaming(
        &mut self,
        from: &ClientOrderId,
        order: OpenOrder,
        reservation: Option<Reservation>,
        rank: Rank,
    ) -> Result<RestingOrder, NotQueued> {
        let cid = order.key.cid.clone();
        let replaced = self
            .orders_open
            .amend_renaming(from, order, reservation, rank)?;
        if *from != cid {
            self.forget_ended(&cid);
        }
        Ok(replaced)
    }

    /// Records that the order queued under `cid` has filled in part, and keeps resting what is
    /// left of it: see [`OpenOrders::record_partial_fill`].
    ///
    /// The caller has already committed `reservation` in place of the order's own, and reported
    /// the earlier one's [`unreported_interest`](Reservation::unreported_interest) or carried it
    /// into `reservation`: dropped, that charge is never reported.
    ///
    /// # Panics
    /// As [`OpenOrders::record_partial_fill`].
    pub fn record_partial_fill(
        &mut self,
        cid: &ClientOrderId,
        state: Open,
        reservation: Option<Reservation>,
    ) {
        self.orders_open
            .record_partial_fill(cid, state, reservation);
    }

    /// Puts `resting` on the book, the order holding its reservation until its deadline if it has
    /// one, unless an order is already resting under its [`ClientOrderId`].
    ///
    /// A client order id names one order at a time, not one for good: once an order has ended its
    /// id may name a new one. So booking forgets how an earlier order under the same id ended,
    /// which keeps an id in at most one place, the book or one ledger, and a snapshot from listing
    /// it twice.
    ///
    /// # Errors
    /// [`AlreadyResting`], with `resting` handed back and nothing changed, if an order is already
    /// resting under its id. See [`OpenOrders::insert`].
    pub fn book(&mut self, resting: RestingOrder) -> Result<(), AlreadyResting> {
        let cid = resting.order.key.cid.clone();
        self.orders_open.insert(resting)?;
        self.forget_ended(&cid);
        Ok(())
    }

    /// Gives each open order with no deadline the one `deadline_for` answers for it. See
    /// [`OpenOrders::resolve_deadlines`].
    ///
    /// # Errors
    /// The first error `deadline_for` returns.
    pub fn resolve_deadlines<E>(
        &mut self,
        deadline_for: impl FnMut(&OpenOrder) -> Result<Option<Timestamp>, E>,
    ) -> Result<(), E> {
        self.orders_open.resolve_deadlines(deadline_for)
    }

    /// Marks the order resting under `cid`, if one does, as queued for the open at `until`. See
    /// [`OpenOrders::queue_until`].
    pub(crate) fn queue_until(&mut self, cid: &ClientOrderId, until: Timestamp) {
        self.orders_open.queue_until(cid, until);
    }

    /// Sets what stands ahead of the order resting under `cid` in its queue: see
    /// [`OpenOrders::set_queue_ahead`].
    ///
    /// # Panics
    /// As [`OpenOrders::set_queue_ahead`].
    pub(crate) fn set_queue_ahead(&mut self, cid: &ClientOrderId, queue_ahead: Option<Decimal>) {
        self.orders_open.set_queue_ahead(cid, queue_ahead);
    }

    /// Sets what is held against the order resting under `cid`: see [`OpenOrders::set_hold`]. The
    /// caller moves the balance.
    ///
    /// # Panics
    /// As [`OpenOrders::set_hold`].
    pub(crate) fn set_hold(
        &mut self,
        cid: &ClientOrderId,
        asset: AssetNameExchange,
        amount: Decimal,
    ) {
        self.orders_open.set_hold(cid, asset, amount);
    }

    /// Counts one more client amend made to the order resting under `cid`: see
    /// [`OpenOrders::count_amend`].
    pub(crate) fn count_amend(&mut self, cid: &ClientOrderId) {
        self.orders_open.count_amend(cid);
    }

    /// Holds `resting` until its venue releases it, with its reservation held against it, unless
    /// an order is already resting under its [`ClientOrderId`]. Forgets how an earlier order under
    /// the id ended, as [`book`](Self::book) does.
    ///
    /// # Errors
    /// [`AlreadyResting`], as for [`book`](Self::book). See [`OpenOrders::hold`].
    pub fn hold(&mut self, resting: RestingOrder) -> Result<(), AlreadyResting> {
        let cid = resting.order.key.cid.clone();
        self.orders_open.hold(resting)?;
        self.forget_ended(&cid);
        Ok(())
    }

    /// The orders held on `instrument`, earliest arrival first, no longer held. See
    /// [`OpenOrders::take_held`].
    pub fn take_held(&mut self, instrument: &InstrumentNameExchange) -> Vec<ClientOrderId> {
        self.orders_open.take_held(instrument)
    }

    /// Drops what the ledgers remember of how an order under `cid` ended, so that the order about
    /// to be recorded under it is the only one they hold.
    fn forget_ended(&mut self, cid: &ClientOrderId) {
        self.orders_cancelled.remove(cid);
        self.orders_filled.remove(cid);
        self.orders_expired.remove(cid);
        self.orders_refused.remove(cid);
    }

    /// Records that `order` was cancelled, so it is reported by a later account snapshot and a
    /// second cancel for it can be told apart from a cancel for an order that never existed.
    ///
    /// Replaces whatever the ledgers held for an earlier order under the same id.
    pub fn ack_cancelled(&mut self, order: Order<ExchangeId, InstrumentNameExchange, Cancelled>) {
        self.forget_ended(&order.key.cid);
        self.orders_cancelled.insert(order.key.cid.clone(), order);
    }

    /// Whether `cid` names an order this account cancelled.
    pub fn is_cancelled(&self, cid: &ClientOrderId) -> bool {
        self.orders_cancelled.contains_key(cid)
    }

    /// Records that `order` filled, so a cancel that loses the race to it can say so and an
    /// order-state lookup can report it.
    ///
    /// Replaces whatever the ledgers held for an earlier order under the same id.
    pub fn ack_filled(&mut self, order: Order<ExchangeId, InstrumentNameExchange, Filled>) {
        self.forget_ended(&order.key.cid);
        self.orders_filled.insert(order.key.cid.clone(), order);
    }

    /// Whether `cid` names an order this account filled.
    pub fn is_filled(&self, cid: &ClientOrderId) -> bool {
        self.orders_filled.contains_key(cid)
    }

    /// How the order `cid` ended, or `None` if it is still open or this account never held it.
    ///
    /// An order a configured `initial_state` reported as cancelled is found too; one it reported
    /// in any other inactive state is not, because a snapshot seeds only open and cancelled orders.
    ///
    /// An id names at most one order at a time, and an id is in at most one place: the book, or
    /// one of the ledgers an order can end in, holding the latest order under it (see
    /// [`book`](Self::book)). So the answer is how the latest order under `cid` ended.
    pub fn order_ended(&self, cid: &ClientOrderId) -> Option<UnindexedInactiveOrder> {
        if self.orders_open.contains(cid) {
            None
        } else if let Some(filled) = self.orders_filled.get(cid) {
            Some(filled.clone().map_state(InactiveOrderState::FullyFilled))
        } else if let Some(cancelled) = self.orders_cancelled.get(cid) {
            Some(cancelled.clone().map_state(InactiveOrderState::Cancelled))
        } else if let Some(expired) = self.orders_expired.get(cid) {
            Some(expired.clone().map_state(InactiveOrderState::Expired))
        } else {
            self.orders_refused
                .get(cid)
                .map(|refused| refused.clone().map_state(InactiveOrderState::OpenFailed))
        }
    }

    /// Records that `order`, accepted and held, was refused on release with the error it carries
    /// as its state, so an order-state lookup can report it. Not listed by an account snapshot,
    /// like a filled order.
    ///
    /// Replaces whatever the ledgers held for an earlier order under the same id.
    pub fn ack_refused(&mut self, order: RefusedOrder) {
        self.forget_ended(&order.key.cid);
        self.orders_refused.insert(order.key.cid.clone(), order);
    }

    /// Records that `order` reached its own deadline, so it is reported by a later account snapshot
    /// and a cancel arriving after it can be told apart from a cancel for an unknown order.
    ///
    /// Replaces whatever the ledgers held for an earlier order under the same id.
    pub fn ack_expired(&mut self, order: Order<ExchangeId, InstrumentNameExchange, Expired>) {
        self.forget_ended(&order.key.cid);
        self.orders_expired.insert(order.key.cid.clone(), order);
    }

    /// Whether `cid` names an order that reached its deadline while this account held it.
    pub fn is_expired(&self, cid: &ClientOrderId) -> bool {
        self.orders_expired.contains_key(cid)
    }

    /// Restates every balance as of `time_exchange`.
    ///
    /// # Open orders keep their own stamps
    /// [`Open::time_exchange`](crate::order::state::Open::time_exchange) is the instant the venue
    /// accepted the order, and an order does not become a different order because time passed. This
    /// used to rewrite it on every advance, which was invisible only because nothing rested: the
    /// venue filled every order on arrival, so `orders_open` held at most what an `initial_state`
    /// seeded.
    ///
    /// It is not invisible once orders rest. Arrival order is half of price-time priority, so
    /// rewriting it would make a matching engine's tie-break depend on when the clock last moved
    /// rather than on when each order arrived — and since every order would be rewritten to the
    /// same instant, there would be no tie-break left at all. It would also make every open order
    /// look newer than the engine's copy on each advance, which is exactly what the `rustrade`
    /// engine's `OrderManager` recency guard reads to decide whether an update is stale.
    pub fn update_time_exchange(&mut self, time_exchange: Timestamp) {
        for balance in self.balances.values_mut() {
            balance.time_exchange = time_exchange;
        }
    }

    pub fn balances(&self) -> impl Iterator<Item = &AssetBalance<AssetNameExchange>> + '_ {
        self.balances.values()
    }

    /// Every open order, in no particular order — see [`OpenOrders::resting`] for the order a
    /// venue matches in.
    pub fn orders_open(
        &self,
    ) -> impl Iterator<Item = &Order<ExchangeId, InstrumentNameExchange, Open>> + '_ {
        self.orders_open.iter()
    }

    pub fn orders_cancelled(
        &self,
    ) -> impl Iterator<Item = &Order<ExchangeId, InstrumentNameExchange, Cancelled>> + '_ {
        self.orders_cancelled.values()
    }

    pub fn orders_expired(
        &self,
    ) -> impl Iterator<Item = &Order<ExchangeId, InstrumentNameExchange, Expired>> + '_ {
        self.orders_expired.values()
    }

    pub fn trades(
        &self,
        time_since: Timestamp,
    ) -> impl Iterator<Item = &Trade<AssetNameExchange, InstrumentNameExchange>> + '_ {
        self.trades
            .iter()
            .filter(move |trade| trade.time_exchange >= time_since)
    }

    /// What `asset`'s balance would be once each of `reservations` that holds it is released in
    /// turn by [`release_reservation`](Self::release_reservation) with `auto_repay_at_cancel`,
    /// changing nothing. `None` for an asset the account has never held.
    ///
    /// For a caller that must know what cancelling orders leaves before it decides to cancel them.
    pub fn balance_after_releases<'a>(
        &self,
        asset: &AssetNameExchange,
        reservations: impl IntoIterator<Item = &'a Reservation>,
        auto_repay_at_cancel: bool,
    ) -> Option<Balance> {
        let mut balance = self.balances.get(asset)?.balance;
        for reservation in reservations {
            if reservation.asset != *asset {
                continue;
            }
            // As `release`, then `repay_loan`, do it.
            balance.free += reservation.amount;
            if auto_repay_at_cancel && !reservation.loan().is_zero() {
                let available = reservation.loan().min(balance.free);
                repay(&mut balance, available);
            }
        }
        Some(balance)
    }

    pub fn balance_mut(
        &mut self,
        asset: &AssetNameExchange,
    ) -> Option<&mut AssetBalance<AssetNameExchange>> {
        self.balances.get_mut(asset)
    }

    pub fn ack_trade(&mut self, trade: Trade<AssetNameExchange, InstrumentNameExchange>) {
        self.trades.push(trade);
    }

    /// Holds `amount` of `asset` against an order, moving it out of `free`.
    ///
    /// `total` is untouched: the asset is still held, it is merely no longer spendable. The held
    /// portion is `total - free`, which is what [`Balance::used`](crate::balance::Balance::used)
    /// reports and what a venue restates to its client.
    ///
    /// # Errors
    /// [`BalanceInsufficient`] if `free` does not cover `amount`. The ledger is left untouched, so
    /// a caller may reject the order and carry on.
    ///
    /// # Panics
    /// Panics if `asset` has no balance. The balances are the venue's own fixture, so an absent one
    /// is a mis-specified account rather than a runtime condition — see [`SimulatedVenue`]'s
    /// caller obligations.
    ///
    /// [`SimulatedVenue`]: crate::exchange::mock::SimulatedVenue
    pub fn reserve(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> Result<AssetBalance<AssetNameExchange>, BalanceInsufficient> {
        let balance = self.balance_expect(asset);

        if balance.balance.free < amount {
            return Err(BalanceInsufficient {
                asset: asset.clone(),
                free: balance.balance.free,
                required: amount,
                borrowable: None,
                min_borrow: None,
                max_borrow: None,
            });
        }

        balance.balance.free -= amount;
        balance.time_exchange = time_exchange;

        Ok(balance.clone())
    }

    /// Settles `amount` of `asset` already held by [`reserve`](Self::reserve) out of the account.
    ///
    /// Only `total` moves: `free` was reduced when the amount was reserved. Reserving and then
    /// settling the same amount therefore lowers both by it, which is what an order that fills on
    /// arrival does.
    ///
    /// # Panics
    /// Panics if `asset` has no balance — see [`reserve`](Self::reserve). Settling more than is
    /// held would take `total` below `free` and break the ledger's invariant, so it panics in debug
    /// builds; callers settle an amount they reserved.
    pub fn settle(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let balance = self.balance_expect(asset);

        debug_assert!(
            balance.balance.total - amount >= balance.balance.free,
            "settling {amount} of {asset} would take total {} below free {}: only a reserved \
             amount may be settled",
            balance.balance.total,
            balance.balance.free
        );

        balance.balance.total -= amount;
        balance.time_exchange = time_exchange;

        balance.clone()
    }

    /// Gives `amount` of `asset` back to `free`, undoing a [`reserve`](Self::reserve) that will
    /// never be settled.
    ///
    /// Only `free` moves: nothing left the account, so `total` is unchanged. This is what a
    /// cancelled, expired or rejected order does to the balance held against it.
    ///
    /// # Panics
    /// Panics if `asset` has no balance — see [`reserve`](Self::reserve). Releasing more than is
    /// held would take `free` above `total` and break the ledger's invariant, so it panics in debug
    /// builds; callers release an amount they reserved.
    pub fn release(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let balance = self.balance_expect(asset);

        debug_assert!(
            balance.balance.free + amount <= balance.balance.total,
            "releasing {amount} of {asset} would take free {} above total {}: only a reserved \
             amount may be released",
            balance.balance.free,
            balance.balance.total
        );

        balance.balance.free += amount;
        balance.time_exchange = time_exchange;

        balance.clone()
    }

    /// Takes back `amount` of `asset` that a [`release`](Self::release) just gave to `free`,
    /// whatever `free` holds now: the exact inverse of `release`.
    ///
    /// For a caller that released a hold to try something in its place and must put the hold back
    /// when that is refused. Unlike [`reserve`](Self::reserve) it is never refused: a
    /// [`charge`](Self::charge) may have taken `free` below zero while the hold was out of it, and
    /// undoing the release must leave `free` there, not refuse to restore the hold.
    ///
    /// # Panics
    /// Panics if `asset` has no balance — see [`reserve`](Self::reserve).
    pub fn restore_hold(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let balance = self.balance_expect(asset);

        balance.balance.free -= amount;
        balance.time_exchange = time_exchange;

        balance.clone()
    }

    /// Moves `amount` of `asset` into the account, or out of it when negative, whatever `free`
    /// holds.
    ///
    /// For a charge the account cannot refuse, such as a holding cost: a venue posts carry whether
    /// or not the account can cover it. `total` and `free` move together, so what is held stays
    /// held, and a debit larger than `free` takes `free` below zero rather than being refused. The
    /// caller reports that, since only it knows what the charge was for.
    ///
    /// # Panics
    /// Panics if `asset` has no balance — see [`reserve`](Self::reserve).
    pub fn charge(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let balance = self.balance_expect(asset);

        balance.balance.total += amount;
        balance.balance.free += amount;
        balance.time_exchange = time_exchange;

        balance.clone()
    }

    /// Moves a [`Delivery`] into the account, or out of it when negative, creating the balance at
    /// zero if the account has never held its asset.
    ///
    /// What a fill delivers: the base a spot buy receives, or the proceeds of a spot sell. A
    /// venue credits the asset an order receives whether or not the account held it before, so
    /// unlike every debit, an absent balance here is not a mis-specified fixture. `total` and
    /// `free` move together, as for [`charge`](Self::charge).
    ///
    /// **Unchecked**, like [`charge`](Self::charge): a negative delivery larger than `free` takes
    /// `free` below zero rather than being refused. [`commit`](Self::commit) is the checked path,
    /// and a fill that can be refused goes through it.
    ///
    /// On a margin account, for an order whose `effect` is [`Repay`](MarginEffect::Repay), what is
    /// delivered into an asset the account owes repays that loan first, interest then principal,
    /// and only the rest is added to `free`. Under any other effect, or on a cash account, all of
    /// it is added to `free`.
    pub fn deliver(
        &mut self,
        delivery: &Delivery,
        effect: MarginEffect,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let repays = self.margin && effect == MarginEffect::Repay;
        let balance = self.balance_or_open(&delivery.asset, time_exchange);

        balance.balance.total += delivery.amount;
        balance.balance.free += delivery.amount;
        let cleared = repays && repay(&mut balance.balance, delivery.amount);
        balance.time_exchange = time_exchange;

        let balance = balance.clone();
        self.loans_changed += u64::from(cleared);
        balance
    }

    /// Gives `reservation` back to `free`, as [`release`](Self::release) does, then, with
    /// `auto_repay_at_cancel`, repays the loan its order took when it was placed
    /// ([`Reservation::loan`]) out of the free balance, interest first.
    ///
    /// What a cancelled, expired or rejected order does to the balance held against it on a margin
    /// account, which repays an unused loan when the order it was taken for ends. Without
    /// `auto_repay_at_cancel` the loan stays owed. A reservation that borrowed nothing is simply
    /// released.
    ///
    /// # Panics
    /// As [`release`](Self::release).
    pub fn release_reservation(
        &mut self,
        reservation: &Reservation,
        auto_repay_at_cancel: bool,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let released = self.release(&reservation.asset, reservation.amount, time_exchange);
        match auto_repay_at_cancel && !reservation.loan().is_zero() {
            false => released,
            true => self.repay_loan(&reservation.asset, reservation.loan(), time_exchange),
        }
    }

    /// Repays up to `amount` of `asset`'s loan out of its free balance, interest first, and never
    /// more than `free` holds.
    ///
    /// # Panics
    /// Panics if `asset` has no balance — see [`reserve`](Self::reserve).
    pub fn repay_loan(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        let balance = self.balance_expect(asset);
        let available = amount.min(balance.balance.free);
        let cleared = repay(&mut balance.balance, available);
        balance.time_exchange = time_exchange;

        let balance = balance.clone();
        self.loans_changed += u64::from(cleared);
        balance
    }

    /// Lends `amount` of `asset` whatever any limit says, and returns the restated balance:
    /// `total`, `free` and the loan rise by it.
    ///
    /// For a delivery the account cannot refuse, such as the underlying an exercised option
    /// delivers; the caller decides how much and reports any limit passed. An asset the account
    /// has never held is opened at zero first.
    ///
    /// # Panics
    /// The caller must call it only on a margin account (see
    /// [`enable_margin`](Self::enable_margin)): debug builds assert it, and a cash account would
    /// otherwise be given a loan it cannot report.
    pub fn lend(
        &mut self,
        asset: &AssetNameExchange,
        amount: Decimal,
        time_exchange: Timestamp,
    ) -> AssetBalance<AssetNameExchange> {
        debug_assert!(self.margin, "AccountState::lend on a cash account");
        self.borrow(asset, amount, time_exchange);
        let balance = self.balance_expect(asset);
        balance.time_exchange = time_exchange;
        balance.clone()
    }

    /// Lends `amount` of `asset`: `total` and `free` rise by it, and so does the loan. An asset the
    /// account has never held is opened at zero first, as a delivery opens one.
    fn borrow(&mut self, asset: &AssetNameExchange, amount: Decimal, time_exchange: Timestamp) {
        let balance = &mut self.balance_or_open(asset, time_exchange).balance;
        balance.total += amount;
        balance.free += amount;
        let margin = balance.margin.get_or_insert_with(MarginDetails::default);
        let opened = margin.borrowed.is_zero();
        margin.borrowed += amount;

        self.loans_changed += u64::from(opened);
    }

    /// `asset`'s balance, opened at zero if the account has never held it, reporting a loan from
    /// the start on a margin account.
    fn balance_or_open(
        &mut self,
        asset: &AssetNameExchange,
        time_exchange: Timestamp,
    ) -> &mut AssetBalance<AssetNameExchange> {
        let margin = self.margin.then(MarginDetails::default);
        // `SmolStr` clones without allocating for an asset name, so the entry API costs nothing
        // on the common path where the balance exists.
        self.balances
            .entry(asset.clone())
            .or_insert_with(|| AssetBalance {
                asset: asset.clone(),
                balance: Balance {
                    margin,
                    ..Balance::new(Decimal::ZERO, Decimal::ZERO)
                },
                time_exchange,
            })
    }

    /// Commits one arriving order's whole ledger effect, or none of it.
    ///
    /// One order's arrival can both settle a fill and take a hold: a taker that the book could
    /// only partly fill settles what traded and reserves against the remainder it leaves resting.
    /// Those are one event at the venue, so they are one operation here — and because every
    /// requirement is tested before anything moves, an arrival this account cannot afford leaves
    /// the ledger exactly as it found it.
    ///
    /// # Why this is not two calls
    /// Settling first and reserving second is the same two moves in the order that can fail
    /// halfway: the settle commits, the reserve is refused, and nothing puts back what `total`
    /// has already lost — [`release`](Self::release) moves only `free`, and its own assertion
    /// fires if it is used as a rollback. The venue would then hold a balance its client never
    /// hears about, silently and for the rest of the run. Asking for the whole requirement up
    /// front is what makes that state unreachable rather than merely avoided.
    ///
    /// # One restatement per asset moved
    /// A balance is an absolute restatement rather than a delta, and a fill is atomic at the
    /// venue, so emitting the state between the settle and the hold would report a balance the
    /// account never held — for the same reason a conservative reservation that had to be released
    /// and re-debited would. [`Committed`] therefore carries one balance per asset the arrival
    /// moved: the one it paid with, and the one it received when that is another asset.
    ///
    /// # What the fill pays back
    /// `credit` is what the fill gives the account, and which [`Credit`] it is decides what it
    /// does:
    /// - **[`PaidBack`](Credit::PaidBack)**, into the paying asset — the margin and realised PnL
    ///   of the part of a CFD fill that closes a position. It counts towards what `free` must
    ///   cover, because one fill can carry both: a CFD flip, closing a long and opening a short in
    ///   one order, is paid back for the long and posts margin for the short, so the flip is
    ///   funded by the long it closes.
    /// - **[`Delivery`](Credit::Delivery)**, into another asset — what a spot fill receives: base
    ///   for a buy, the proceeds for a sell, each net of any fee charged in it. It funds nothing,
    ///   since it is not the asset paid with, and it is [delivered](Self::deliver) whether or not
    ///   the account held that asset before. It is negative only for a fill whose fee exceeds
    ///   what it receives, and then that asset's `free` must cover the excess too.
    ///
    /// Nothing is credited until every requirement is known to be covered, so a refusal still
    /// leaves the ledger exactly as it was. `None` is an arrival with nothing to pay back: an
    /// order that rests having traded nothing.
    ///
    /// # What a margin account lends and repays
    /// On a margin account, for an order whose `effect` is [`Borrow`](MarginEffect::Borrow), a
    /// requirement `free` and the credit do not cover borrows the shortfall of the paying asset,
    /// raised to [`lending.min_borrow`](Lending::min_borrow) if it is less, if that loan is within
    /// both of `lending`'s limits: [`borrowable`](Lending::borrowable), and what
    /// [`max_borrow`](Lending::max_borrow) leaves once what the account already owes of the asset,
    /// principal plus interest, is counted. The loan is taken with the rest of the arrival, or not
    /// at all. [`Committed::borrowed`] says how much was lent, and [`Committed::excess_borrowed`]
    /// how much of it the minimum added, which stays free. A paying asset the account has never
    /// held has nothing free, and is opened when the loan is taken. A cash account, and an order
    /// with another effect, ignore `lending`, and a negative `borrowable` lends nothing.
    ///
    /// For an order whose `effect` is [`Repay`](MarginEffect::Repay), what the credit delivers
    /// repays the loan of the asset it is delivered into, as [`deliver`](Self::deliver) does.
    ///
    /// # Errors
    /// [`BalanceInsufficient`], naming the asset short, if `free` plus a credit into the paying
    /// asset, plus what may be borrowed, does not cover [`settled`](Debit::settled) +
    /// [`reserved`](Debit::reserved), or if a negative credit into another asset exceeds that
    /// asset's `free`. The ledger is left untouched.
    ///
    /// # Panics
    /// Panics if the paying asset has no balance and the arrival borrows none of it — see
    /// [`reserve`](Self::reserve). Debug-asserts that a [`PaidBack`](Credit::PaidBack) credit is
    /// not negative.
    pub fn commit(
        &mut self,
        debit: &Debit,
        credit: Option<&Credit>,
        effect: MarginEffect,
        lending: Lending,
        time_exchange: Timestamp,
    ) -> Result<Committed, BalanceInsufficient> {
        let Loan {
            borrowed,
            excess_borrowed,
        } = self.loan_for(debit, credit, effect, lending)?;
        let (funding, delivery) = funding_of(debit, credit);
        let required = debit.settled + debit.reserved;

        // Applied only now that every requirement is covered, so a refusal moves nothing.
        if !borrowed.is_zero() {
            self.borrow(&debit.asset, borrowed, time_exchange);
        }
        if !funding.is_zero() {
            let balance = self.balance_expect(&debit.asset);
            balance.balance.total += funding;
            balance.balance.free += funding;
        }

        // Infallible: `free` now covers the whole requirement. `total` cannot fall below `free`,
        // which the reserve takes the whole requirement out of, and whatever was reserved and not
        // settled stays held.
        self.reserve(&debit.asset, required, time_exchange)?;
        let paid = self.settle(&debit.asset, debit.settled, time_exchange);
        let received = delivery.map(|delivery| self.deliver(delivery, effect, time_exchange));

        Ok(Committed {
            paid,
            received,
            borrowed,
            excess_borrowed,
        })
    }

    /// The loan [`commit`](Self::commit) would take for the same arguments, moving nothing.
    ///
    /// # Errors
    /// As [`commit`](Self::commit), which refuses exactly what this does.
    ///
    /// # Panics
    /// If a cash account has no balance in the paying asset, as [`commit`](Self::commit) does.
    #[allow(clippy::expect_used)] // Documented panic: an absent balance is a mis-specified fixture.
    pub(super) fn loan_for(
        &self,
        debit: &Debit,
        credit: Option<&Credit>,
        effect: MarginEffect,
        lending: Lending,
    ) -> Result<Loan, BalanceInsufficient> {
        let (funding, delivery) = funding_of(debit, credit);

        // Asked for as one requirement, so a refusal refuses the arrival rather than half of it.
        // A margin account lends the shortfall, or the asset's minimum borrow if that is more,
        // within what the venue allows. It never lends less than the minimum, so a minimum the
        // venue cannot lend refuses the arrival.
        // A margin account borrows even an asset it has never held, which it opens on lending.
        let Lending {
            borrowable,
            min_borrow,
            max_borrow,
        } = lending;
        let required = debit.settled + debit.reserved;
        let lends = self.margin && effect == MarginEffect::Borrow;
        let free = match self.margin {
            true => self.free(&debit.asset),
            false => {
                self.balances
                    .get(&debit.asset)
                    .expect("SimulatedVenue has Balance for all configured Instrument assets")
                    .balance
                    .free
            }
        };
        // What the cap leaves, when it leaves less than the leverage limit does: the cap is then
        // the limit that decides, and a refusal names it. A tie leaves the leverage limit deciding.
        let capped = max_borrow
            .map(|cap| self.cap_room(&debit.asset, cap))
            .filter(|room| *room < borrowable);
        let lendable = capped.unwrap_or(borrowable);
        let shortfall = required - (free + funding);
        let least = shortfall.max(min_borrow);
        let loan = match shortfall > Decimal::ZERO {
            false => Loan::default(),
            true if lends && least <= lendable => Loan {
                borrowed: least,
                excess_borrowed: least - shortfall,
            },
            true => {
                return Err(BalanceInsufficient {
                    asset: debit.asset.clone(),
                    free: free + funding,
                    required,
                    borrowable: lends.then_some(lendable.max(Decimal::ZERO)),
                    // Named only when it is what was refused: the shortfall alone was lendable, so
                    // the loan refused is the minimum it was raised to.
                    min_borrow: (lends && shortfall <= lendable).then_some(min_borrow),
                    max_borrow: max_borrow.filter(|_| lends && capped.is_some()),
                });
            }
        };

        // A delivery that takes rather than gives -- a fill whose fee exceeds what it receives --
        // must be covered before anything moves too. An asset never held has nothing free.
        if let Some(delivery) = delivery.filter(|delivery| delivery.amount.is_sign_negative()) {
            let free = self
                .balances
                .get(&delivery.asset)
                .map_or(Decimal::ZERO, |balance| balance.balance.free);
            if free + delivery.amount < Decimal::ZERO {
                return Err(BalanceInsufficient {
                    asset: delivery.asset.clone(),
                    free,
                    required: -delivery.amount,
                    borrowable: None,
                    min_borrow: None,
                    max_borrow: None,
                });
            }
        }

        Ok(loan)
    }

    #[allow(clippy::expect_used)] // Documented panic: an absent balance is a mis-specified fixture.
    fn balance_expect(
        &mut self,
        asset: &AssetNameExchange,
    ) -> &mut AssetBalance<AssetNameExchange> {
        self.balances
            .get_mut(asset)
            .expect("SimulatedVenue has Balance for all configured Instrument assets")
    }
}

/// Repays up to `available` of `balance`'s loan, interest first, then principal, out of its
/// `total` and `free`, and returns whether that repaid the last of its principal. Repays nothing
/// from a `available` that is not positive, or from a balance that owes nothing.
fn repay(balance: &mut Balance, available: Decimal) -> bool {
    let Some(margin) = balance.margin.as_mut() else {
        return false;
    };
    let available = available.max(Decimal::ZERO);
    let interest = margin.interest.min(available);
    let principal = margin.borrowed.min(available - interest);
    margin.interest -= interest;
    margin.borrowed -= principal;

    let repaid = interest + principal;
    balance.total -= repaid;
    balance.free -= repaid;
    principal > Decimal::ZERO && margin.borrowed.is_zero()
}

/// The loan one arrival takes: see [`Committed::borrowed`] and [`Committed::excess_borrowed`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Loan {
    pub borrowed: Decimal,
    pub excess_borrowed: Decimal,
}

/// What `credit` pays back into the asset `debit` pays with, and what it delivers into another.
fn funding_of<'a>(debit: &Debit, credit: Option<&'a Credit>) -> (Decimal, Option<&'a Delivery>) {
    match credit {
        Some(Credit::PaidBack(amount)) => {
            debug_assert!(
                !amount.is_sign_negative(),
                "a credit of {amount} {} is negative: a loss beyond the margin is debited",
                debit.asset
            );
            (*amount, None)
        }
        Some(Credit::Delivery(delivery)) => (Decimal::ZERO, Some(delivery)),
        None => (Decimal::ZERO, None),
    }
}

/// What one arriving order does to one asset's balance, as a single commitment.
///
/// Both fields are denominated in [`asset`](Self::asset) and inclusive of fees. They are one
/// asset, not two, because they come from one order: which asset an order pays with is decided by
/// its instrument and its side, and an order has one of each. That is what makes an arrival a
/// single ledger operation rather than two that must be kept in step.
///
/// The three arrivals a [`SimulatedVenue`] can have are the three shapes of this type:
///
/// | arrival | `settled` | `reserved` |
/// |---|---|---|
/// | fills in full | the fill | zero |
/// | rests, having traded nothing | zero | the reservation |
/// | fills in part and rests the remainder | the fill | the remainder's reservation |
///
/// [`SimulatedVenue`]: crate::exchange::mock::SimulatedVenue
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Debit {
    /// Which asset the order pays with: quote for a buy or a CFD, base for a spot sell.
    pub asset: AssetNameExchange,

    /// Left the account outright, because it traded. Lowers `free` and `total` alike.
    pub settled: Decimal,

    /// Held against a remainder that is still working. Lowers `free` and leaves `total`, so it is
    /// still the account's until whatever it is held against settles or is released.
    pub reserved: Decimal,
}

/// What one fill gives the account. See [`AccountState::commit`].
///
/// Two kinds, because where a credit goes decides what it does: one paid back into the asset the
/// order paid with funds that order, and one delivered in another asset does not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Credit {
    /// Paid back into the asset the order paid with: the margin and realised PnL of the part of a
    /// CFD fill that closes a position. Zero for a fill that closes nothing, and never negative,
    /// since a loss beyond the margin is part of the debit.
    PaidBack(Decimal),
    /// Delivered in another asset: what a spot fill receives.
    Delivery(Delivery),
}

/// What a spot fill delivers, in the asset it receives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// The asset received: base for a buy, quote for a sell.
    pub asset: AssetNameExchange,
    /// Denominated in [`asset`](Self::asset), net of any fee charged in it. Negative only for a
    /// fill whose fee exceeds what it receives.
    pub amount: Decimal,
}

/// The balances one [`AccountState::commit`] restated, one per asset it moved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Committed {
    /// The asset the order paid with, or held against it.
    pub paid: AssetBalance<AssetNameExchange>,
    /// The asset a spot fill delivered, which is never the one paid with. `None` for an arrival
    /// that moved one asset: a CFD fill, or an order that rests having traded nothing.
    pub received: Option<AssetBalance<AssetNameExchange>>,
    /// How much of the paying asset a margin account lent the arrival. Zero when it lent nothing.
    pub borrowed: Decimal,
    /// How much of [`borrowed`](Self::borrowed) the paying asset's minimum borrow lent beyond the
    /// arrival's shortfall. The arrival does not spend it, so it stays free. Zero when the loan
    /// was the shortfall.
    pub excess_borrowed: Decimal,
}

impl Committed {
    /// How much of [`borrowed`](Self::borrowed) the arrival's shortfall took: the loan less what
    /// the minimum borrow added.
    pub fn shortfall_borrowed(&self) -> Decimal {
        self.borrowed - self.excess_borrowed
    }
}

/// A ledger operation asked for more of an asset than `free` covers.
///
/// Carries the asset and both sides of the comparison so the caller can report them without
/// re-reading the ledger it has just been refused by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceInsufficient {
    /// The asset short of what was asked for.
    pub asset: AssetNameExchange,
    /// Freely-spendable amount at the moment of refusal.
    pub free: Decimal,
    /// Amount the operation asked for.
    pub required: Decimal,
    /// How much of the asset a margin account would have lent, or `None` when the account lends
    /// nothing, as a cash account does.
    pub borrowable: Option<Decimal>,
    /// The asset's minimum borrow, when it is why a margin account refused: the venue would have
    /// lent the shortfall, but not the minimum the loan was raised to. `None` otherwise.
    pub min_borrow: Option<Decimal>,
    /// The asset's borrow cap, when it is the limit that refused: it left less to lend than the
    /// leverage limit, and less than the loan. [`borrowable`](Self::borrowable) is then what the
    /// cap left. `None` otherwise.
    pub max_borrow: Option<Decimal>,
}

/// What a margin account may lend one arrival of the asset it pays with, as its venue judged it.
/// Passed to [`AccountState::commit`], which a cash account, or an order that does not borrow,
/// leaves unread.
///
/// The default lends nothing, has no minimum and no cap.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Lending {
    /// The most the leverage limit lets the account borrow of the asset now.
    pub borrowable: Decimal,
    /// The least one loan of the asset may be: a smaller loan is raised to it.
    pub min_borrow: Decimal,
    /// The most the account may owe of the asset, principal plus interest, counting the new loan,
    /// or `None` when the asset has no cap. The account counts what it already owes against it.
    pub max_borrow: Option<Decimal>,
}

/// An account snapshot lists one [`ClientOrderId`] more than once among the orders it seeds.
///
/// A snapshot seeds open and cancelled orders, and a client order id names one order at a time,
/// so it can be listed once among them. Two entries under one id would leave the venue to choose
/// which order it holds, silently.
///
/// Also what restoring an [`AccountStateSnapshot`] that lists one id twice among its open orders,
/// or twice among its cancelled, filled, expired or refused ones, returns.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("account snapshot lists {0} more than once among its orders")]
pub struct DuplicateSeededOrder(pub ClientOrderId);

/// An [`AccountState`] as plain data, which [`AccountState::from_snapshot`] rebuilds exactly: one
/// part of a [`SimulatedVenueSnapshot`](crate::exchange::mock::venue::SimulatedVenueSnapshot).
///
/// Listed in a fixed order (balances by asset, ended orders by id, trades as booked), so two
/// snapshots of one state are equal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct AccountStateSnapshot {
    balances: Vec<AssetBalance<AssetNameExchange>>,
    orders_open: Vec<OpenOrderEntry>,
    orders_cancelled: Vec<Order<ExchangeId, InstrumentNameExchange, Cancelled>>,
    orders_filled: Vec<Order<ExchangeId, InstrumentNameExchange, Filled>>,
    orders_expired: Vec<Order<ExchangeId, InstrumentNameExchange, Expired>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    orders_refused: Vec<RefusedOrder>,
    trades: Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    margin: bool,
    loans_changed: u64,
}

impl AccountStateSnapshot {
    /// Whether the account was a margin account.
    pub fn margin(&self) -> bool {
        self.margin
    }

    /// The asset of each balance, in order.
    pub(crate) fn balance_assets(&self) -> impl Iterator<Item = &AssetNameExchange> + '_ {
        self.balances.iter().map(|balance| &balance.asset)
    }

    /// Every instrument an open, ended or traded order names, possibly more than once.
    pub(crate) fn instruments(&self) -> impl Iterator<Item = &InstrumentNameExchange> + '_ {
        self.orders_open
            .iter()
            .map(|entry| &entry.resting.order.key.instrument)
            .chain(
                self.orders_cancelled
                    .iter()
                    .map(|order| &order.key.instrument),
            )
            .chain(self.orders_filled.iter().map(|order| &order.key.instrument))
            .chain(
                self.orders_expired
                    .iter()
                    .map(|order| &order.key.instrument),
            )
            .chain(
                self.orders_refused
                    .iter()
                    .map(|order| &order.key.instrument),
            )
            .chain(self.trades.iter().map(|trade| &trade.instrument))
    }
}

impl AccountState {
    /// This account as plain data: see [`AccountStateSnapshot`].
    pub fn snapshot(&self) -> AccountStateSnapshot {
        fn by_id<State: Clone>(
            orders: &FnvHashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, State>>,
        ) -> Vec<Order<ExchangeId, InstrumentNameExchange, State>> {
            orders
                .iter()
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .map(|(_, order)| order.clone())
                .collect()
        }

        AccountStateSnapshot {
            balances: self
                .balances
                .iter()
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .map(|(_, balance)| balance.clone())
                .collect(),
            orders_open: self.orders_open.entries(),
            orders_cancelled: by_id(&self.orders_cancelled),
            orders_filled: by_id(&self.orders_filled),
            orders_expired: by_id(&self.orders_expired),
            orders_refused: by_id(&self.orders_refused),
            trades: self.trades.clone(),
            margin: self.margin,
            loans_changed: self.loans_changed,
        }
    }

    /// The account `snapshot` describes, exactly as it was when [`snapshot`](Self::snapshot) was
    /// taken.
    ///
    /// # Errors
    /// [`DuplicateSeededOrder`] if `snapshot` lists one [`ClientOrderId`] twice among its open
    /// orders, or twice among its cancelled, its filled, its expired or its refused orders.
    pub fn from_snapshot(snapshot: AccountStateSnapshot) -> Result<Self, DuplicateSeededOrder> {
        fn by_id<State>(
            orders: Vec<Order<ExchangeId, InstrumentNameExchange, State>>,
        ) -> Result<
            FnvHashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, State>>,
            DuplicateSeededOrder,
        > {
            let mut map = FnvHashMap::default();
            for order in orders {
                let cid = order.key.cid.clone();
                if map.insert(cid.clone(), order).is_some() {
                    return Err(DuplicateSeededOrder(cid));
                }
            }
            Ok(map)
        }

        let AccountStateSnapshot {
            balances,
            orders_open,
            orders_cancelled,
            orders_filled,
            orders_expired,
            orders_refused,
            trades,
            margin,
            loans_changed,
        } = snapshot;
        Ok(Self {
            balances: balances
                .into_iter()
                .map(|balance| (balance.asset.clone(), balance))
                .collect(),
            orders_open: OpenOrders::from_entries(orders_open)
                .map_err(|AlreadyResting(resting)| DuplicateSeededOrder(resting.order.key.cid))?,
            orders_cancelled: by_id(orders_cancelled)?,
            orders_filled: by_id(orders_filled)?,
            orders_expired: by_id(orders_expired)?,
            orders_refused: by_id(orders_refused)?,
            trades,
            margin,
            loans_changed,
        })
    }
}

/// Seeds an account from a snapshot, as a [`SimulatedVenue`] does from its `initial_state`.
///
/// # Errors
/// [`DuplicateSeededOrder`] if the snapshot lists one [`ClientOrderId`] more than once among its
/// open and cancelled orders.
///
/// [`SimulatedVenue`]: crate::exchange::mock::SimulatedVenue
impl TryFrom<UnindexedAccountSnapshot> for AccountState {
    type Error = DuplicateSeededOrder;

    fn try_from(value: UnindexedAccountSnapshot) -> Result<Self, Self::Error> {
        let UnindexedAccountSnapshot {
            exchange: _,
            balances,
            instruments,
        } = value;

        let balances = balances
            .into_iter()
            .map(|asset_balance| (asset_balance.asset.clone(), asset_balance))
            .collect();

        let mut orders_open = OpenOrders::default();
        let mut orders_cancelled = FnvHashMap::default();
        for OrderReport { order, .. } in
            instruments.into_iter().flat_map(|snapshot| snapshot.orders)
        {
            match &order.state {
                OrderState::Active(_) => {
                    // `as_open` yields `None` for an active order that is not yet open — an
                    // `OpenInFlight`, which has no venue-side existence to record.
                    let Some(open) = as_open(order) else {
                        continue;
                    };
                    let cid = open.key.cid.clone();
                    if orders_cancelled.contains_key(&cid) {
                        return Err(DuplicateSeededOrder(cid));
                    }
                    // Seeded, not booked here: the venue holds nothing against it.
                    orders_open
                        .insert(RestingOrder::new(open, None))
                        .map_err(|_| DuplicateSeededOrder(cid))?;
                }
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    let cid = order.key.cid.clone();
                    if orders_open.contains(&cid) || orders_cancelled.contains_key(&cid) {
                        return Err(DuplicateSeededOrder(cid));
                    }
                    let cancelled = cancelled.clone();
                    orders_cancelled.insert(
                        cid,
                        Order {
                            key: order.key,
                            side: order.side,
                            price: order.price,
                            quantity: order.quantity,
                            kind: order.kind,
                            time_in_force: order.time_in_force,
                            state: cancelled,
                        },
                    );
                }
                // Not seeded: see `order_ended`.
                OrderState::Inactive(_) => {}
            }
        }

        Ok(Self {
            balances,
            orders_open,
            orders_cancelled,
            orders_filled: FnvHashMap::default(),
            orders_expired: FnvHashMap::default(),
            orders_refused: FnvHashMap::default(),
            trades: vec![],
            margin: false,
            loans_changed: 0,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
mod tests {
    use super::*;
    use crate::{
        balance::Balance,
        exchange::mock::fixtures::{funded, seeded_gtd, spot_config_holding},
        order::{
            UnindexedOrder,
            id::OrderId,
            state::{Cancelled, Filled},
        },
    };
    use jiff::SignedDuration;
    use rust_decimal_macros::dec;

    fn usd() -> AssetNameExchange {
        AssetNameExchange::new("usd")
    }

    fn account_with_usd(amount: Decimal) -> AccountState {
        AccountState::new(
            FnvHashMap::from_iter([(usd(), funded(usd(), amount))]),
            OpenOrders::default(),
            FnvHashMap::default(),
            vec![],
        )
    }

    fn usd_balance(account: &AccountState) -> Balance {
        let Some(balance) = account.balances().find(|balance| balance.asset == usd()) else {
            panic!("the account holds usd");
        };
        balance.balance
    }

    /// A CFD flip: what closing the old position pays back funds the margin the new one posts,
    /// so a requirement above `free` alone is met, and the remainder's hold stays held.
    #[test]
    fn a_credit_counts_towards_the_requirement_it_arrives_with() {
        let mut account = account_with_usd(dec!(100));
        let debit = Debit {
            asset: usd(),
            settled: dec!(250),
            reserved: dec!(40),
        };

        let credit = Credit::PaidBack(dec!(200));

        let Ok(committed) = account.commit(
            &debit,
            Some(&credit),
            MarginEffect::NoSideEffect,
            Lending::default(),
            Timestamp::MIN,
        ) else {
            panic!("100 free plus a 200 credit covers 290");
        };

        // total: 100 + 200 credited - 250 settled; free: that, less the 40 still held.
        assert_eq!(committed.paid.balance, Balance::new(dec!(50), dec!(10)));
        assert_eq!(
            committed.received, None,
            "a CFD credit restates the asset it paid with"
        );
        assert_eq!(usd_balance(&account), Balance::new(dec!(50), dec!(10)));
    }

    #[test]
    fn a_refused_commit_applies_none_of_its_credit() {
        let mut account = account_with_usd(dec!(100));
        let debit = Debit {
            asset: usd(),
            settled: dec!(250),
            reserved: dec!(60),
        };

        let credit = Credit::PaidBack(dec!(200));

        let Err(insufficient) = account.commit(
            &debit,
            Some(&credit),
            MarginEffect::NoSideEffect,
            Lending::default(),
            Timestamp::MIN,
        ) else {
            panic!("100 free plus a 200 credit does not cover 310");
        };

        assert_eq!(
            insufficient,
            BalanceInsufficient {
                asset: usd(),
                free: dec!(300),
                required: dec!(310),
                borrowable: None,
                min_borrow: None,
                max_borrow: None,
            }
        );
        assert_eq!(usd_balance(&account), Balance::new(dec!(100), dec!(100)));
    }

    fn btc() -> AssetNameExchange {
        AssetNameExchange::new("btc")
    }

    fn balance_of(account: &AccountState, asset: &AssetNameExchange) -> Option<Balance> {
        account
            .balances()
            .find(|balance| &balance.asset == asset)
            .map(|balance| balance.balance)
    }

    /// A spot buy pays quote and receives base: the base funds nothing, is restated as its own
    /// balance, and is created at zero when the account never held it.
    #[test]
    fn a_credit_into_another_asset_is_delivered_and_restated_separately() {
        let mut account = account_with_usd(dec!(100));
        let debit = Debit {
            asset: usd(),
            settled: dec!(100),
            reserved: dec!(0),
        };
        let credit = Credit::Delivery(Delivery {
            asset: btc(),
            amount: dec!(2),
        });

        let Ok(committed) = account.commit(
            &debit,
            Some(&credit),
            MarginEffect::NoSideEffect,
            Lending::default(),
            Timestamp::MIN,
        ) else {
            panic!("100 free covers 100");
        };

        assert_eq!(committed.paid.balance, Balance::new(dec!(0), dec!(0)));
        let Some(received) = committed.received else {
            panic!("a credit into another asset restates that asset");
        };
        assert_eq!(received.asset, btc());
        assert_eq!(received.balance, Balance::new(dec!(2), dec!(2)));
        assert_eq!(
            balance_of(&account, &btc()),
            Some(Balance::new(dec!(2), dec!(2)))
        );
    }

    /// A credit into another asset is not the asset paid with, so it cannot fund the debit.
    #[test]
    fn a_credit_into_another_asset_does_not_fund_the_debit() {
        let mut account = account_with_usd(dec!(100));
        let debit = Debit {
            asset: usd(),
            settled: dec!(101),
            reserved: dec!(0),
        };
        let credit = Credit::Delivery(Delivery {
            asset: btc(),
            amount: dec!(1000),
        });

        let Err(insufficient) = account.commit(
            &debit,
            Some(&credit),
            MarginEffect::NoSideEffect,
            Lending::default(),
            Timestamp::MIN,
        ) else {
            panic!("100 free does not cover 101, whatever another asset is credited");
        };

        assert_eq!(
            insufficient,
            BalanceInsufficient {
                asset: usd(),
                free: dec!(100),
                required: dec!(101),
                borrowable: None,
                min_borrow: None,
                max_borrow: None,
            }
        );
        assert_eq!(usd_balance(&account), Balance::new(dec!(100), dec!(100)));
        assert_eq!(
            balance_of(&account, &btc()),
            None,
            "a refusal creates nothing"
        );
    }

    /// A fill whose fee exceeds what it receives takes the excess from the asset it receives, and
    /// is refused, moving nothing, when that asset cannot cover it.
    #[test]
    fn a_negative_delivery_must_be_covered_by_its_own_asset() {
        let mut account = AccountState::new(
            FnvHashMap::from_iter([
                (usd(), funded(usd(), dec!(3))),
                (btc(), funded(btc(), dec!(1))),
            ]),
            OpenOrders::default(),
            FnvHashMap::default(),
            vec![],
        );
        let debit = Debit {
            asset: btc(),
            settled: dec!(1),
            reserved: dec!(0),
        };
        let short = Credit::Delivery(Delivery {
            asset: usd(),
            amount: dec!(-4),
        });

        let Err(insufficient) = account.commit(
            &debit,
            Some(&short),
            MarginEffect::NoSideEffect,
            Lending::default(),
            Timestamp::MIN,
        ) else {
            panic!("3 usd free does not cover a 4 usd excess fee");
        };
        assert_eq!(
            insufficient,
            BalanceInsufficient {
                asset: usd(),
                free: dec!(3),
                required: dec!(4),
                borrowable: None,
                min_borrow: None,
                max_borrow: None,
            }
        );
        assert_eq!(
            balance_of(&account, &btc()),
            Some(Balance::new(dec!(1), dec!(1)))
        );
        assert_eq!(usd_balance(&account), Balance::new(dec!(3), dec!(3)));

        let covered = Credit::Delivery(Delivery {
            asset: usd(),
            amount: dec!(-2),
        });
        let Ok(committed) = account.commit(
            &debit,
            Some(&covered),
            MarginEffect::NoSideEffect,
            Lending::default(),
            Timestamp::MIN,
        ) else {
            panic!("3 usd free covers a 2 usd excess fee");
        };
        assert_eq!(committed.paid.balance, Balance::new(dec!(0), dec!(0)));
        assert_eq!(
            committed.received.map(|balance| balance.balance),
            Some(Balance::new(dec!(1), dec!(1)))
        );
    }

    #[test]
    fn a_charge_moves_total_and_free_together_and_may_take_free_negative() {
        let mut account = account_with_usd(dec!(100));
        account.reserve(&usd(), dec!(60), Timestamp::MIN).unwrap();

        let charged = account.charge(&usd(), dec!(-50), Timestamp::MIN);
        assert_eq!(charged.balance, Balance::new(dec!(50), dec!(-10)));
        assert_eq!(usd_balance(&account), Balance::new(dec!(50), dec!(-10)));

        let credited = account.charge(&usd(), dec!(15), Timestamp::MIN);
        assert_eq!(credited.balance, Balance::new(dec!(65), dec!(5)));
    }

    #[test]
    fn restoring_a_hold_undoes_its_release_even_with_free_below_zero() {
        let mut account = account_with_usd(dec!(100));
        account.reserve(&usd(), dec!(60), Timestamp::MIN).unwrap();
        let _ = account.charge(&usd(), dec!(-50), Timestamp::MIN);
        assert_eq!(usd_balance(&account), Balance::new(dec!(50), dec!(-10)));

        let released = account.release(&usd(), dec!(60), Timestamp::MIN);
        assert_eq!(released.balance, Balance::new(dec!(50), dec!(50)));

        let later = Timestamp::MIN + SignedDuration::from_secs(1);
        let restored = account.restore_hold(&usd(), dec!(60), later);
        assert_eq!(
            restored.balance,
            Balance::new(dec!(50), dec!(-10)),
            "held again although free is below the hold"
        );
        assert_eq!(restored.time_exchange, later);
        assert_eq!(usd_balance(&account), Balance::new(dec!(50), dec!(-10)));
    }

    /// A snapshot holding `orders`, as a configured `initial_state` would.
    fn snapshot_of(orders: impl IntoIterator<Item = UnindexedOrder>) -> UnindexedAccountSnapshot {
        let mut orders = orders.into_iter();
        let first = orders.next().unwrap();
        let mut snapshot = spot_config_holding("1", "1000", first).initial_state;
        snapshot.instruments[0]
            .orders
            .extend(orders.map(OrderReport::state_only));
        snapshot
    }

    fn open(cid: &str) -> UnindexedOrder {
        let at = Timestamp::MIN;
        seeded_gtd(cid, "100", at, at + SignedDuration::from_hours(24))
    }

    fn ended(
        cid: &str,
        state: OrderState<AssetNameExchange, InstrumentNameExchange>,
    ) -> UnindexedOrder {
        UnindexedOrder { state, ..open(cid) }
    }

    fn cancelled(cid: &str) -> UnindexedOrder {
        let at = Timestamp::MIN;
        ended(
            cid,
            OrderState::inactive(Cancelled::new(OrderId::new(cid), at, None)),
        )
    }

    /// One id listed twice among the orders a snapshot seeds is refused, rather than one of them
    /// silently winning, whichever two of open and cancelled they are.
    #[test]
    fn a_snapshot_seeding_one_id_twice_is_refused() {
        for (orders, case) in [
            ([open("x"), open("x")], "open twice"),
            ([open("x"), cancelled("x")], "open, then cancelled"),
            ([cancelled("x"), open("x")], "cancelled, then open"),
            ([cancelled("x"), cancelled("x")], "cancelled twice"),
        ] {
            assert_eq!(
                AccountState::try_from(snapshot_of(orders)).err(),
                Some(DuplicateSeededOrder(ClientOrderId::new("x"))),
                "{case}"
            );
        }
    }

    /// An order the snapshot does not seed holds no id, so it cannot clash with one it does.
    #[test]
    fn an_order_a_snapshot_does_not_seed_does_not_clash() {
        let at = Timestamp::MIN;
        let filled = ended(
            "x",
            OrderState::fully_filled(Filled::new(OrderId::new("x"), at, dec!(1), None)),
        );

        let Ok(account) = AccountState::try_from(snapshot_of([filled, open("x")])) else {
            panic!("a filled order is not seeded");
        };
        assert!(account.orders().contains(&ClientOrderId::new("x")));
    }

    /// A margin account owing 30 usd of principal and 1 of interest out of 100 held, as one seeded
    /// from a live margin account does: no loan has opened through it, so its count starts at zero.
    fn account_owing_usd() -> AccountState {
        let owing = AssetBalance::new(
            usd(),
            Balance::new_margin(dec!(100), dec!(100), dec!(30), dec!(1)),
            Timestamp::MIN,
        );
        let mut account = AccountState::new(
            FnvHashMap::from_iter([(usd(), owing)]),
            OpenOrders::default(),
            FnvHashMap::default(),
            vec![],
        );
        account.enable_margin();
        account
    }

    /// Lending of up to 1,000 by the leverage limit, under a cap of 40, which leaves 9 to an
    /// account already owing 31 (30 principal and 1 interest).
    fn capped_at_40() -> Lending {
        Lending {
            borrowable: dec!(1000),
            min_borrow: Decimal::ZERO,
            max_borrow: Some(dec!(40)),
        }
    }

    fn usd_debit(settled: Decimal) -> Debit {
        Debit {
            asset: usd(),
            settled,
            reserved: Decimal::ZERO,
        }
    }

    #[test]
    fn the_cap_counts_the_principal_and_interest_already_owed() {
        let mut account = account_owing_usd();
        let at = Timestamp::MIN;

        let Err(insufficient) = account.commit(
            &usd_debit(dec!(110)),
            None,
            MarginEffect::Borrow,
            capped_at_40(),
            at,
        ) else {
            panic!("a shortfall of 10 is more than the 9 the cap leaves");
        };
        assert_eq!(
            insufficient,
            BalanceInsufficient {
                asset: usd(),
                free: dec!(100),
                required: dec!(110),
                borrowable: Some(dec!(9)),
                min_borrow: None,
                max_borrow: Some(dec!(40)),
            }
        );

        let Ok(committed) = account.commit(
            &usd_debit(dec!(109)),
            None,
            MarginEffect::Borrow,
            capped_at_40(),
            at,
        ) else {
            panic!("a shortfall of 9 is what the cap leaves");
        };
        assert_eq!(committed.borrowed, dec!(9));
        assert_eq!(account.owed(&usd()), dec!(40));
    }

    #[test]
    fn a_debt_past_the_cap_does_not_name_it_when_the_leverage_limit_lends_nothing_either() {
        let mut account = account_owing_usd();

        // Owing 31 under a cap of 20 leaves nothing, the same as the leverage limit, so the cap
        // is not the tighter limit, however far past it the debt is.
        let Err(insufficient) = account.commit(
            &usd_debit(dec!(110)),
            None,
            MarginEffect::Borrow,
            Lending {
                borrowable: Decimal::ZERO,
                min_borrow: Decimal::ZERO,
                max_borrow: Some(dec!(20)),
            },
            Timestamp::MIN,
        ) else {
            panic!("nothing may be lent");
        };
        assert_eq!(insufficient.borrowable, Some(Decimal::ZERO));
        assert_eq!(insufficient.max_borrow, None);
    }

    #[test]
    fn an_order_that_does_not_borrow_is_refused_naming_neither_lending_nor_cap() {
        let mut account = account_owing_usd();

        let Err(insufficient) = account.commit(
            &usd_debit(dec!(110)),
            None,
            MarginEffect::NoSideEffect,
            capped_at_40(),
            Timestamp::MIN,
        ) else {
            panic!("an order that does not borrow pays with the 100 free alone");
        };
        assert_eq!(insufficient.borrowable, None);
        assert_eq!(insufficient.max_borrow, None);
    }

    #[test]
    fn the_loan_count_changes_only_when_a_principal_is_repaid_to_zero() {
        let mut account = account_owing_usd();
        let at = Timestamp::MIN;

        account.deliver(
            &Delivery {
                asset: btc(),
                amount: dec!(1),
            },
            MarginEffect::Repay,
            at,
        );
        assert_eq!(
            account.loans_changed(),
            0,
            "a delivery into an asset owing nothing repays no loan"
        );

        // The 1 interest, then 10 of the principal.
        account.repay_loan(&usd(), dec!(11), at);
        assert_eq!(
            account.loans_changed(),
            0,
            "20 of the principal is still owed"
        );

        account.repay_loan(&usd(), dec!(20), at);
        assert_eq!(account.loans_changed(), 1);
        assert_eq!(account.loans().count(), 0);
    }

    #[test]
    fn balance_after_releases_predicts_releasing_each_reservation_in_turn() {
        let held = |amount, borrowed, excess_borrowed| Reservation {
            asset: usd(),
            amount,
            borrowed,
            excess_borrowed,
            effect: MarginEffect::Borrow,
            unreported_interest: vec![],
            located: None,
        };
        // The second's loan is more than the first's repay leaves free, so the order counts.
        let reservations = [
            held(dec!(1), dec!(1), Decimal::ZERO),
            held(dec!(1), dec!(1), dec!(2)),
            Reservation {
                asset: AssetNameExchange::new("eur"),
                ..held(dec!(5), dec!(5), Decimal::ZERO)
            },
        ];
        let at = Timestamp::now();
        let account = || {
            AccountState::new(
                FnvHashMap::from_iter([(
                    usd(),
                    AssetBalance::new(
                        usd(),
                        Balance::new_margin(dec!(2), Decimal::ZERO, dec!(4), dec!(0.5)),
                        at,
                    ),
                )]),
                OpenOrders::default(),
                FnvHashMap::default(),
                vec![],
            )
        };

        let mut predictions = vec![];
        for auto_repay_at_cancel in [true, false] {
            let predicted =
                account().balance_after_releases(&usd(), &reservations, auto_repay_at_cancel);

            let mut released = account();
            for reservation in reservations.iter().filter(|held| held.asset == usd()) {
                released.release_reservation(reservation, auto_repay_at_cancel, at);
            }
            assert_eq!(predicted, Some(usd_balance(&released)));
            predictions.push(predicted);
        }
        assert_ne!(predictions[0], predictions[1], "only one of them repays");
        assert_eq!(
            account().balance_after_releases(&AssetNameExchange::new("eur"), &reservations, true),
            None,
            "an asset never held"
        );
    }
}
