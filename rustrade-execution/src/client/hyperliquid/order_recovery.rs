//! How a Hyperliquid client learns how the orders it held as live ended while its account stream
//! was disconnected, on the venue-neutral machinery of [`crate::client::order_recovery`].
//!
//! The SDK reconnects the account stream's socket itself and resubscribes, and says so only in
//! passing: it sends [`Message::NoData`](hyperliquid_rust_sdk::Message::NoData) to every
//! subscription when the socket drops, and the venue opens each resubscribed `userFills` with a
//! snapshot of recent fills. `orderUpdates` opens with no snapshot, so an order that ended while the
//! socket was down is never reported on it. [`ReconnectWatch`] reads a drop followed by a fills
//! snapshot as a reconnect, once the snapshot's fills have been sent on, and wakes the task
//! [`spawn_order_checks`] starts. That task lists the open orders once, with
//! `frontendOpenOrders`, and asks `orderStatus` about each order held as live that the listing no
//! longer shows.
//!
//! # A lookup after a modify
//!
//! A modify keeps the cloid on the order it places. While that order rests, `orderStatus` by the
//! cloid answers with the order it replaced, as `canceled` (seen on testnet, for perpetual, spot
//! and trigger orders); once it has ended, with its own end. So a `canceled` record by cloid does
//! not show that the order has ended. [`find_orders`] settles it with a listing of the open
//! orders. The check after a reconnect needs no second listing: it asks only about orders its
//! own listing did not show, so none of them rested then.

use super::carried::{CarriedFills, carry_into_open, carry_into_report};
use super::common::{
    OPEN_ORDERS_INFO, OpenOrder, OrderTerms, cid_to_cloid, info, open_order_to_order,
    order_update_to_order, record_cid, user_info,
};
use crate::{
    UnindexedAccountEvent, UnindexedAccountSnapshot,
    client::VenueOrderStatus,
    client::dedup::{SharedDedupCache, dedup_key_from_event, is_duplicate},
    client::order_recovery::{
        KnownLiveOrders, NoPendingFills, ORDER_LOOKUPS_IN_FLIGHT, OpenListing, OrderLookup,
        SharedKnownLiveOrders, UncheckedOrders, recover_ended_orders,
    },
    error::UnindexedClientError,
    order::{
        Order, UnindexedOrderKey,
        id::ClientOrderId,
        report::OrderReport,
        state::{ActiveOrderState, Cancelled, InactiveOrderState, Open, OrderState},
    },
};
use ethers::types::H160;
use fnv::{FnvHashMap, FnvHashSet};
use futures::{StreamExt as _, TryStreamExt as _, future::try_join_all};
use hyperliquid_rust_sdk::{BasicOrder, InfoClient, OrderUpdate, TradeInfo, UserFillsData};
use rust_decimal::Decimal;
use rustrade_instrument::{exchange::ExchangeId, instrument::name::InstrumentNameExchange};
use smol_str::format_smolstr;
use std::{collections::BTreeSet, future::Future, sync::Arc};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace};
use uuid::Uuid;

/// What `orderStatus` answers.
#[derive(Debug, serde::Deserialize)]
struct OrderStatusResponse {
    /// `order` when the venue knows the order asked about, `unknownOid` when it does not.
    status: String,
    /// The order's record, present with `order`.
    #[serde(default)]
    order: Option<OrderRecord>,
}

/// An order record as `orderStatus` answers with it: the shape `orderUpdates` sends, as the SDK's
/// [`OrderUpdate`], and the order's [`OrderTerms`].
///
/// Not the SDK's `OrderInfo`, which requires a `tif` the venue sends as `null` on a trigger order.
#[derive(Debug, Clone)]
pub(super) struct OrderRecord {
    pub(super) update: OrderUpdate,
    pub(super) terms: OrderTerms,
}

impl<'de> serde::Deserialize<'de> for OrderRecord {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Record {
            order: RecordOrder,
            status: String,
            status_timestamp: u64,
        }
        #[derive(serde::Deserialize)]
        struct RecordOrder {
            #[serde(flatten)]
            order: BasicOrder,
            #[serde(flatten)]
            terms: OrderTerms,
        }

        let Record {
            order: RecordOrder { order, terms },
            status,
            status_timestamp,
        } = Record::deserialize(deserializer)?;
        Ok(Self {
            update: OrderUpdate {
                order,
                status,
                status_timestamp,
            },
            terms,
        })
    }
}

/// How `orderStatus` is asked about the order under a client order id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusQuery {
    /// By the cloid of an order placed through this client.
    Cloid(Uuid),
    /// By the venue id of an order placed without a cloid, which is reported under it
    /// ([`record_cid`]).
    Oid(u64),
}

impl StatusQuery {
    /// How to ask about the order under `cid`, or `None` for an id no Hyperliquid order is reported
    /// under.
    fn of(cid: &ClientOrderId) -> Option<Self> {
        if let Some(cloid) = cid_to_cloid(cid) {
            return Some(Self::Cloid(cloid));
        }
        // Only an oid's own spelling: `parse` also takes `+7` and `007`, which no order is
        // reported under.
        let oid = cid.0.parse::<u64>().ok()?;
        (format_smolstr!("{oid}") == cid.0).then_some(Self::Oid(oid))
    }

    /// The `orderStatus` request body for the order of the wallet at `address`.
    fn body(self, address: H160) -> String {
        // `{:?}` on H160 renders the full 0x-prefixed form the endpoint expects; see `user_info`.
        match self {
            Self::Cloid(cloid) => format!(
                r#"{{"type":"orderStatus","user":"{address:?}","oid":"0x{}"}}"#,
                cloid.simple()
            ),
            Self::Oid(oid) => {
                format!(r#"{{"type":"orderStatus","user":"{address:?}","oid":{oid}}}"#)
            }
        }
    }
}

/// The record `orderStatus` (weight 2) holds of the order under `cid` in the wallet at `address`,
/// or `None` when it knows no order under that id.
///
/// An id that is neither a cloid nor an oid is not asked about. A record found by an oid that
/// carries a cloid is `None` too: this client reports that order under its cloid, so the oid does
/// not name it.
///
/// After a modify this can be the record of the order replaced, as cancelled, while its
/// replacement rests (see [A lookup after a modify](self#a-lookup-after-a-modify)). Use
/// [`find_orders`] unless the order is known not to rest.
///
/// # Errors
///
/// When the request fails, or the answer does not parse or is neither an order nor `unknownOid`.
pub(super) async fn fetch_order_record(
    info_client: &InfoClient,
    address: H160,
    cid: &ClientOrderId,
) -> Result<Option<OrderRecord>, UnindexedClientError> {
    let Some(query) = StatusQuery::of(cid) else {
        debug!(%cid, "Not a Hyperliquid cloid or oid, so no order is reported under it");
        return Ok(None);
    };
    let Some(record) = fetch_status(info_client, query.body(address)).await? else {
        return Ok(None);
    };
    let order = &record.update.order;
    let names =
        record_cid(order.cloid.as_deref(), order.oid).is_some_and(|reported| reported == *cid);
    if !names {
        debug!(%cid, oid = order.oid, cloid = ?order.cloid, "Hyperliquid reports this order under another id");
    }
    Ok(names.then_some(record))
}

/// The record `orderStatus` (weight 2) holds of the order the venue addresses as `oid` in the
/// wallet at `address`, whatever client order id it carries, or `None` when it knows no such
/// order. This is the one way to ask for an order a modify replaced: the cloid is on its
/// replacement too, and which of the two a lookup by cloid finds changes as the replacement ends
/// (see [A lookup after a modify](self#a-lookup-after-a-modify)).
///
/// # Errors
///
/// As [`fetch_order_record`].
pub(super) async fn fetch_record_by_oid(
    info_client: &InfoClient,
    address: H160,
    oid: u64,
) -> Result<Option<OrderRecord>, UnindexedClientError> {
    fetch_status(info_client, StatusQuery::Oid(oid).body(address)).await
}

/// What `orderStatus` answers to `body`: the order's record, or `None` for `unknownOid`.
async fn fetch_status(
    info_client: &InfoClient,
    body: String,
) -> Result<Option<OrderRecord>, UnindexedClientError> {
    let response: OrderStatusResponse = info(info_client, "orderStatus", body).await?;
    match (response.status.as_str(), response.order) {
        ("order", Some(record)) => Ok(Some(record)),
        ("unknownOid", _) => Ok(None),
        (status, _) => Err(UnindexedClientError::Internal(format!(
            "Hyperliquid orderStatus answered status {status:?} with no order"
        ))),
    }
}

/// An order as [`find_orders`] finds it.
#[derive(Debug, Clone)]
pub(super) struct FoundOrder {
    source: OrderSource,
    /// The record of the order a modify replaced with this one, where the lookup read it first.
    replaced: Option<OrderRecord>,
}

/// What a lookup read an order from.
#[derive(Debug, Clone)]
enum OrderSource {
    /// `orderStatus`, live or ended.
    Record(OrderRecord),
    /// The open orders, so it rests.
    Listing(OpenOrder),
}

impl FoundOrder {
    /// The order `record` is of, replacing none the lookup read.
    pub(super) fn recorded(record: OrderRecord) -> Self {
        Self {
            source: OrderSource::Record(record),
            replaced: None,
        }
    }

    /// The coin the order is on.
    pub(super) fn coin(&self) -> &str {
        match &self.source {
            OrderSource::Record(record) => &record.update.order.coin,
            OrderSource::Listing(row) => &row.coin,
        }
    }

    fn oid(&self) -> u64 {
        match &self.source {
            OrderSource::Record(record) => record.update.order.oid,
            OrderSource::Listing(row) => row.oid,
        }
    }
}

/// The order each of `cids` names in the wallet at `address`, by client order id. One that names
/// no order the venue knows is absent, as [`fetch_order_record`] says.
///
/// Each distinct id costs one `orderStatus` (weight 2), up to [`ORDER_LOOKUPS_IN_FLIGHT`] at once.
/// Only where some are found `canceled` by cloid, which may be the record of an order a modify
/// replaced (see [A lookup after a modify](self#a-lookup-after-a-modify)):
/// - the open orders are listed once for them all, with one `frontendOpenOrders` (weight 20) per
///   DEX they are on. One listed under the same cloid and another oid is the order, live;
/// - each not listed is asked about once more (weight 2), as its replacement may have ended
///   since the first answer, and the second answer is taken.
///
/// Either way, an order found under another oid than the first answer's keeps that first record,
/// for what filled before the modify ([`status_from_found`]).
///
/// # Errors
///
/// When any request fails, or its answer does not parse: an order cannot then be told live from
/// ended.
pub(super) async fn find_orders<'a>(
    info_client: &InfoClient,
    address: H160,
    cids: impl IntoIterator<Item = &'a ClientOrderId>,
) -> Result<FnvHashMap<ClientOrderId, FoundOrder>, UnindexedClientError> {
    let distinct: FnvHashSet<&ClientOrderId> = cids.into_iter().collect();
    let records = fetch_order_records(info_client, address, distinct).await?;
    let (doubtful, settled): (Vec<_>, Vec<_>) = records
        .into_iter()
        .partition(|(_, record)| may_be_replaced(record));
    let mut found: FnvHashMap<_, _> = settled
        .into_iter()
        .map(|(cid, record)| (cid, FoundOrder::recorded(record)))
        .collect();

    // None when no order is doubtful, so nothing is listed.
    let dexes: BTreeSet<Option<&str>> = doubtful
        .iter()
        .map(|(_, record)| dex_of(&record.update.order.coin))
        .collect();
    let rows: Vec<OpenOrder> = try_join_all(
        dexes
            .into_iter()
            .map(|dex| user_info::<Vec<OpenOrder>>(info_client, OPEN_ORDERS_INFO, address, dex)),
    )
    .await?
    .into_iter()
    .flatten()
    .collect();

    let mut unlisted = FnvHashMap::default();
    for (cid, replaced) in doubtful {
        match rows.iter().find(|row| is_replacement(row, &replaced)) {
            Some(row) => {
                let order = FoundOrder {
                    source: OrderSource::Listing(row.clone()),
                    replaced: Some(replaced),
                };
                found.insert(cid, order);
            }
            None => {
                unlisted.insert(cid, replaced);
            }
        }
    }
    for (cid, record) in fetch_order_records(info_client, address, unlisted.keys()).await? {
        let replaced = unlisted
            .remove(&cid)
            .filter(|first| first.update.order.oid != record.update.order.oid);
        let source = OrderSource::Record(record);
        found.insert(cid, FoundOrder { source, replaced });
    }
    Ok(found)
}

/// [`fetch_order_record`] of each of `cids`, up to [`ORDER_LOOKUPS_IN_FLIGHT`] at once, leaving out
/// those that name no order.
async fn fetch_order_records<'a>(
    info_client: &InfoClient,
    address: H160,
    cids: impl IntoIterator<Item = &'a ClientOrderId>,
) -> Result<Vec<(ClientOrderId, OrderRecord)>, UnindexedClientError> {
    // Collected first: a stream borrowing the caller's iterator would not be `Send`.
    let lookups: Vec<_> = cids
        .into_iter()
        .map(|cid| async move {
            let record = fetch_order_record(info_client, address, cid).await?;
            Ok::<_, UnindexedClientError>(record.map(|record| (cid.clone(), record)))
        })
        .collect();
    let records: Vec<_> = futures::stream::iter(lookups)
        .buffer_unordered(ORDER_LOOKUPS_IN_FLIGHT)
        .try_collect()
        .await?;
    Ok(records.into_iter().flatten().collect())
}

/// Whether `record`, found by a client order id, may be of an order a modify replaced: a modify
/// ends that order as `canceled`, and the two share only a cloid.
fn may_be_replaced(record: &OrderRecord) -> bool {
    record.update.status == "canceled" && record.update.order.cloid.is_some()
}

/// Whether the open order `row` is the one a modify placed in place of the order `replaced`
/// records: the same cloid on the same coin, under another oid. A row under the same oid is that
/// order itself, listed from before it ended.
fn is_replacement(row: &OpenOrder, replaced: &OrderRecord) -> bool {
    let replaced = &replaced.update.order;
    let same_cloid = |(row, replaced): (&String, &String)| row.eq_ignore_ascii_case(replaced);
    row.coin == replaced.coin
        && row.oid != replaced.oid
        && row
            .cloid
            .as_ref()
            .zip(replaced.cloid.as_ref())
            .is_some_and(same_cloid)
}

/// The HIP-3 DEX whose listing shows orders on `coin`, or `None` for the default listing, which
/// shows those on the default DEX's perpetuals and on spot pairs.
fn dex_of(coin: &str) -> Option<&str> {
    coin.split_once(':').map(|(dex, _)| dex)
}

/// The error of a lookup of `cid` that found the order in a form that does not convert: not an
/// answer, so it is never read as the order being unknown.
pub(super) fn unreadable_record(cid: &ClientOrderId) -> UnindexedClientError {
    UnindexedClientError::Internal(format!(
        "Hyperliquid's record or open orders row of {cid} does not convert"
    ))
}

/// The [`OrderLookup`] a [`status_from_found`] answer gives: a live order, and one whose record
/// does not convert, have not ended, so they are asked about again rather than retired on a
/// guess.
pub(super) fn lookup_of(status: Option<VenueOrderStatus>) -> OrderLookup {
    match status {
        Some(VenueOrderStatus::Ended(order)) => OrderLookup::Ended(order),
        Some(VenueOrderStatus::Unknown) => OrderLookup::Unknown,
        Some(VenueOrderStatus::Live(_)) | None => OrderLookup::NotEnded,
    }
}

/// What the order `record` says of the order under `key`, the key it was asked about: live, in
/// its state, or how it ended. Hyperliquid's `orderStatus` reports a live order as well as an
/// ended one, so one request answers a lookup.
///
/// The record is of an order on the key's instrument, which the caller has checked. What the order
/// carried from one a modify replaced ([`CarriedFills`]) is added to its quantity and fill. `None`
/// for a record that does not convert (logged at `warn`).
fn status_from_record(
    key: UnindexedOrderKey,
    record: &OrderRecord,
    carried: &CarriedFills,
) -> Option<VenueOrderStatus> {
    let mut report = order_update_to_order(
        &record.update,
        &record.terms,
        key.exchange,
        key.instrument.clone(),
    )?;
    carry_into_report(&mut report, carried.get(record.update.order.oid));
    let OrderReport {
        order:
            Order {
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state,
                ..
            },
        ..
    } = report;
    match state {
        OrderState::Active(ActiveOrderState::Open(state)) => {
            Some(VenueOrderStatus::Live(Box::new(Order {
                key,
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state,
            })))
        }
        // The record converts an order it reports live to `Open` only.
        OrderState::Active(_) => None,
        OrderState::Inactive(state) => Some(VenueOrderStatus::Ended(Box::new(Order {
            key,
            side,
            price,
            quantity,
            kind,
            time_in_force,
            state,
        }))),
    }
}

/// What the `found` order says of the order under `key`, the key it was asked about: live, in its
/// state, or how it ended.
///
/// `instrument` is the instrument the order's coin names, `None` for a market this client does not
/// trade. An order on another instrument than the key's is [`VenueOrderStatus::Unknown`]. A found
/// order carries `key`, so a strategy the venue does not record survives. `None` for an order that
/// does not convert (logged at `warn`).
///
/// What filled before a modify is added to the order's quantity and fill. Where the lookup read
/// the order it replaced, what that one had filled is first recorded in `carried`, which keeps it
/// for later reports unless it holds better ([`CarriedFills::carry_at_least`]).
pub(super) fn status_from_found(
    key: UnindexedOrderKey,
    found: &FoundOrder,
    instrument: Option<InstrumentNameExchange>,
    carried: &CarriedFills,
) -> Option<VenueOrderStatus> {
    if instrument.as_ref() != Some(&key.instrument) {
        debug!(cid = %key.cid, asked = %key.instrument, coin = %found.coin(), "Hyperliquid order is on another instrument than asked");
        return Some(VenueOrderStatus::Unknown);
    }
    let replaced = found.replaced.as_ref();
    if let Some(filled) = replaced.and_then(|record| cancelled_fill(record, &key, carried)) {
        carried.carry_at_least(found.oid(), filled);
    }
    match &found.source {
        OrderSource::Record(record) => status_from_record(key, record, carried),
        OrderSource::Listing(row) => {
            let mut order = open_order_to_order(row, key.exchange, key.instrument.clone())?;
            carry_into_open(&mut order, carried.get(row.oid));
            Some(VenueOrderStatus::Live(Box::new(Order { key, ..order })))
        }
    }
}

/// What the order under `key` that `record` reports cancelled had filled in all, with what it
/// carried from one a modify replaced; `None` when the record does not read as cancelled, or does
/// not say what filled.
pub(super) fn cancelled_fill(
    record: &OrderRecord,
    key: &UnindexedOrderKey,
    carried: &CarriedFills,
) -> Option<Decimal> {
    let mut report = order_update_to_order(
        &record.update,
        &record.terms,
        key.exchange,
        key.instrument.clone(),
    )?;
    carry_into_report(&mut report, carried.get(record.update.order.oid));
    match report.order.state {
        OrderState::Inactive(InactiveOrderState::Cancelled(Cancelled {
            filled_quantity, ..
        })) => filled_quantity,
        _ => None,
    }
}

/// The client order ids of the open-order `rows` on `instruments`, given by `to_instrument` the
/// instrument each row's coin names.
///
/// `to_instrument` answers `None` for a coin it cannot name, whether of a market the client does
/// not trade or a spot coin missing from `spotMeta`. Neither can be on one of `instruments`, which
/// are those of orders the client has seen, so such a row is left out. Were it one of the orders
/// asked about, its lookup is what finds that out.
pub(super) fn listed_cids(
    rows: &[OpenOrder],
    instruments: &[InstrumentNameExchange],
    mut to_instrument: impl FnMut(&str) -> Option<InstrumentNameExchange>,
) -> FnvHashSet<ClientOrderId> {
    let wanted: FnvHashSet<&InstrumentNameExchange> = instruments.iter().collect();
    let mut listed = FnvHashSet::default();
    for row in rows {
        let Some(instrument) = to_instrument(&row.coin) else {
            continue;
        };
        if !wanted.contains(&instrument) {
            continue;
        }
        // A row whose cloid is malformed names no order of this client's (`record_cid` warns).
        listed.extend(record_cid(row.cloid.as_deref(), row.oid));
    }
    listed
}

/// Hold each open order in `snapshot` as live, for a reconnect to ask about if the stream misses
/// its end.
pub(super) fn remember_snapshot(
    known: &SharedKnownLiveOrders,
    snapshot: &UnindexedAccountSnapshot,
) {
    let mut known = known.lock();
    for order in snapshot
        .instruments
        .iter()
        .flat_map(|instrument| &instrument.orders)
        .map(|report| &report.order)
    {
        if let OrderState::Active(ActiveOrderState::Open(open)) = &order.state {
            known.live(&order.key, order.quantity, order.kind, open);
        }
    }
}

/// Hold each of `orders` as live, for a reconnect to ask about if the stream misses its end.
pub(super) fn remember_open<'a>(
    known: &SharedKnownLiveOrders,
    orders: impl IntoIterator<Item = &'a Order<ExchangeId, InstrumentNameExchange, Open>>,
) {
    let mut known = known.lock();
    for order in orders {
        known.live(&order.key, order.quantity, order.kind, &order.state);
    }
}

/// Send `event` on the account stream, having learnt from it what [`KnownLiveOrders`] learns.
///
/// The set's lock is held across the send, as the order check holds it across its own, so an order
/// this stream reports ending and the check reach the consumer in the order they were decided, and
/// the order is reported once.
///
/// Returns whether it was sent, which it is unless the consumer has gone.
pub(super) fn send_observed(
    known: &SharedKnownLiveOrders,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    event: UnindexedAccountEvent,
) -> bool {
    let known = KnownLiveOrders::observes(&event.kind).then(|| {
        let mut known = known.lock();
        known.observe(&event);
        known
    });
    let sent = tx.send(event).is_ok();
    drop(known);
    sent
}

/// Send on the fills of one `userFills` message, `fills`, then tell `reconnects` it was sent, so
/// that the snapshot opening a resubscription reaches the stream before the order check it wakes.
/// `convert` turns a fill into its event, or `None` for one the client leaves out.
///
/// Hyperliquid opens a `userFills` subscription with a snapshot of recent fills, and the SDK
/// resubscribes on every reconnect, so each reconnect redelivers fills already sent. A trade is a
/// delta the consumer accumulates, so redelivering one would double-count filled quantity and
/// fees: each fill is sent once, by `dedup`. Order updates, on the sibling task, are deliberately
/// not deduplicated: they are absolute state, so a replayed one is idempotent, while dropping one
/// could strand the consumer on stale state.
///
/// Fills are sent plainly rather than through [`send_observed`]: a Hyperliquid fill carries no
/// cumulative fill of its order, so [`KnownLiveOrders`] learns nothing from one. Its order's
/// `filled` update ends it there.
///
/// Returns whether every event was sent, which it is unless the consumer has gone.
pub(super) fn send_fills(
    fills: &UserFillsData,
    mut convert: impl FnMut(&TradeInfo) -> Option<UnindexedAccountEvent>,
    dedup: &SharedDedupCache,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    reconnects: &mut ReconnectWatch,
) -> bool {
    for fill in &fills.fills {
        let Some(event) = convert(fill) else {
            continue;
        };
        if let Some(key) = dedup_key_from_event(&event)
            && is_duplicate(dedup, key)
        {
            trace!(
                tid = fill.tid,
                "Hyperliquid dedup: skipping fill already delivered"
            );
            continue;
        }
        if tx.send(event).is_err() {
            return false;
        }
    }
    reconnects.fills_sent(fills.is_snapshot);
    true
}

/// Reads the SDK's reconnects off the account stream's `userFills` subscription, and wakes the
/// order check after each (see the [module docs](self)).
#[derive(Debug)]
pub(super) struct ReconnectWatch {
    /// Whether the socket has dropped since the last snapshot.
    dropped: bool,
    reconnected: Arc<Notify>,
}

impl ReconnectWatch {
    /// A watch that wakes `reconnected` after each reconnect.
    pub(super) fn new(reconnected: Arc<Notify>) -> Self {
        Self {
            dropped: false,
            reconnected,
        }
    }

    /// The socket dropped: the SDK sent `NoData`.
    pub(super) fn dropped(&mut self) {
        self.dropped = true;
    }

    /// A `userFills` message, a snapshot when `is_snapshot` says so, has been sent on. A snapshot
    /// after a drop opens the resubscription, so the socket is back and the fills the snapshot
    /// carries have reached the stream: the order check may run.
    pub(super) fn fills_sent(&mut self, is_snapshot: Option<bool>) {
        if self.dropped && is_snapshot == Some(true) {
            self.dropped = false;
            self.reconnected.notify_one();
        }
    }
}

/// Start the task that checks how the orders held as live ended while the account stream was
/// disconnected, each time `reconnected` is woken, until `cancel` is cancelled.
///
/// Each check is [`recover_ended_orders`] over every instrument with an order held: one listing of
/// them all by `list_open`, and `lookup` for each order held that the listing no longer shows. The
/// fills the venue's snapshot redelivered have been sent before the task is woken, so it has no
/// fills to wait for. A failed check is retried while connected, on the backoff that function
/// documents, and a reconnect does not bring a retry forward.
pub(super) fn spawn_order_checks<L, LFut, Q, QFut>(
    exchange: ExchangeId,
    known: SharedKnownLiveOrders,
    reconnected: Arc<Notify>,
    cancel: CancellationToken,
    tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
    list_open: L,
    lookup: Q,
) where
    L: Fn(Vec<InstrumentNameExchange>) -> LFut + Send + Sync + 'static,
    LFut: Future<Output = Result<FnvHashSet<ClientOrderId>, UnindexedClientError>> + Send,
    Q: Fn(UnindexedOrderKey) -> QFut + Send + Sync + 'static,
    QFut: Future<Output = Result<OrderLookup, UnindexedClientError>> + Send,
{
    tokio::spawn(async move {
        let mut unchecked = UncheckedOrders::default();
        loop {
            let due = unchecked.next_due(&NoPendingFills);
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                () = reconnected.notified() => {
                    let held = known.lock().instruments();
                    unchecked.open(held);
                }
                // `select!` builds every branch's future, disabled or not, so the fallback is only
                // never polled.
                () = tokio::time::sleep_until(due.unwrap_or_else(tokio::time::Instant::now)),
                    if due.is_some() => {}
            }
            // Dropping a check part-way loses nothing: each lookup and each listing's instruments
            // are settled as soon as they end.
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                () = recover_ended_orders(
                    exchange,
                    &known,
                    &mut unchecked,
                    &NoPendingFills,
                    &tx,
                    OpenListing::Batched,
                    &list_open,
                    // Hyperliquid's lookup needs no venue order id.
                    |key, _| lookup(key),
                ) => {}
            }
        }
    });
}

#[cfg(test)]
// Test code: panics on bad input are acceptable
#[allow(clippy::unwrap_used)]
pub(super) mod tests {
    use super::super::common::info_tests::info_client_against;
    use super::*;
    use crate::{
        AccountEventKind,
        error::{ApiError, OrderError},
        order::{
            OrderKey,
            id::{OrderId, StrategyId, VenueOrderId},
            state::InactiveOrderState,
        },
    };
    use futures::FutureExt as _;
    use jiff::Timestamp;
    use rust_decimal_macros::dec;
    use rustrade_integration::collection::snapshot::Snapshot;
    use std::time::Duration;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    pub(in crate::client::hyperliquid) const CID: &str = "873ce360-db32-4c79-9534-57fc5b02fbe1";
    pub(in crate::client::hyperliquid) const CLOID: &str = "0x873ce360db324c79953457fc5b02fbe1";

    fn btc() -> InstrumentNameExchange {
        InstrumentNameExchange::new("BTC-USDC-PERP")
    }

    fn key(cid: &str) -> UnindexedOrderKey {
        OrderKey {
            exchange: ExchangeId::HyperliquidPerp,
            instrument: btc(),
            strategy: StrategyId::new("strategy"),
            cid: ClientOrderId::new(cid),
        }
    }

    /// An order record as `orderStatus` returns it, with the fields the venue sends beyond those
    /// the SDK's type models, and the `null` time in force of a trigger order.
    pub(in crate::client::hyperliquid) fn record_json(
        coin: &str,
        status: &str,
        sz: &str,
        cloid: Option<&str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "order": {
                "coin": coin, "side": "B", "limitPx": "60000.0", "sz": sz, "oid": 42,
                "timestamp": 1_790_000_000_000_u64, "triggerCondition": "N/A", "isTrigger": false,
                "triggerPx": "0.0", "children": [], "isPositionTpsl": false, "reduceOnly": false,
                "orderType": "Limit", "origSz": "0.01", "tif": null, "cloid": cloid
            },
            "status": status,
            "statusTimestamp": 1_790_000_001_000_u64
        })
    }

    fn record(coin: &str, status: &str, sz: &str) -> OrderRecord {
        serde_json::from_value(record_json(coin, status, sz, Some(CLOID))).unwrap()
    }

    /// A server answering every info request with `body`.
    async fn serve(body: serde_json::Value) -> (MockServer, InfoClient) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let client = info_client_against(server.uri()).await;
        (server, client)
    }

    #[test]
    fn an_order_is_asked_about_by_its_cloid_or_its_oid() {
        let cloid = StatusQuery::of(&ClientOrderId::new(CID)).unwrap();
        assert_eq!(cloid, StatusQuery::Cloid(Uuid::try_parse(CID).unwrap()));
        assert!(
            cloid
                .body(H160::zero())
                .contains(&format!(r#""oid":"{CLOID}""#))
        );

        let oid = StatusQuery::of(&ClientOrderId::new("60908759016")).unwrap();
        assert_eq!(oid, StatusQuery::Oid(60_908_759_016));
        assert!(oid.body(H160::zero()).contains(r#""oid":60908759016}"#));
    }

    #[test]
    fn an_id_no_order_is_reported_under_is_not_asked_about() {
        for cid in [
            "+7",
            "007",
            "",
            "not-an-id",
            "873CE360-DB32-4C79-9534-57FC5B02FBE1",
            "18446744073709551616",
        ] {
            assert_eq!(StatusQuery::of(&ClientOrderId::new(cid)), None, "{cid:?}");
        }
    }

    #[tokio::test]
    async fn a_known_order_is_found_by_its_cloid() {
        let (server, client) = serve(serde_json::json!({
            "status": "order",
            "order": record_json("BTC", "canceled", "0.01", Some(CLOID)),
        }))
        .await;

        let found = fetch_order_record(&client, H160::zero(), &ClientOrderId::new(CID))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(found.update.status, "canceled");
        let requests = server.received_requests().await.unwrap();
        let body = String::from_utf8(requests[0].body.clone()).unwrap();
        assert!(body.contains(r#""type":"orderStatus""#), "{body}");
        assert!(body.contains(CLOID), "{body}");
    }

    #[tokio::test]
    async fn an_order_the_venue_does_not_know_is_none() {
        let (_server, client) = serve(serde_json::json!({"status": "unknownOid"})).await;

        let found = fetch_order_record(&client, H160::zero(), &ClientOrderId::new(CID))
            .await
            .unwrap();

        assert!(found.is_none());
    }

    #[tokio::test]
    async fn an_oid_does_not_name_an_order_that_carries_a_cloid() {
        let (_server, client) = serve(serde_json::json!({
            "status": "order",
            "order": record_json("BTC", "canceled", "0.01", Some(CLOID)),
        }))
        .await;

        let found = fetch_order_record(&client, H160::zero(), &ClientOrderId::new("42"))
            .await
            .unwrap();

        assert!(found.is_none(), "reported under its cloid, not its oid");
    }

    #[tokio::test]
    async fn an_oid_names_an_order_placed_without_a_cloid() {
        let (server, client) = serve(serde_json::json!({
            "status": "order",
            "order": record_json("BTC", "canceled", "0.01", None),
        }))
        .await;

        let found = fetch_order_record(&client, H160::zero(), &ClientOrderId::new("42"))
            .await
            .unwrap();

        assert_eq!(found.unwrap().update.order.oid, 42);
        let requests = server.received_requests().await.unwrap();
        let body = String::from_utf8(requests[0].body.clone()).unwrap();
        assert!(body.contains(r#""oid":42}"#), "{body}");
    }

    #[tokio::test]
    async fn an_id_no_order_is_reported_under_sends_no_request() {
        let (server, client) = serve(serde_json::json!({"status": "unknownOid"})).await;

        let found = fetch_order_record(&client, H160::zero(), &ClientOrderId::new("not-an-id"))
            .await
            .unwrap();

        assert!(found.is_none());
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_answer_that_is_neither_an_order_nor_unknown_is_an_error() {
        let (_server, client) = serve(serde_json::json!({"status": "order"})).await;

        let found = fetch_order_record(&client, H160::zero(), &ClientOrderId::new(CID)).await;

        assert!(matches!(found, Err(UnindexedClientError::Internal(_))));
    }

    /// The lookup a reconnect's check reads from `record`.
    fn lookup_from_record(
        key: UnindexedOrderKey,
        record: &OrderRecord,
        instrument: Option<InstrumentNameExchange>,
    ) -> OrderLookup {
        let found = FoundOrder::recorded(record.clone());
        lookup_of(status_from_found(
            key,
            &found,
            instrument,
            &CarriedFills::default(),
        ))
    }

    fn ended(lookup: OrderLookup) -> crate::order::UnindexedInactiveOrder {
        match lookup {
            OrderLookup::Ended(order) => *order,
            other => panic!("expected an ended order, got {other:?}"),
        }
    }

    #[test]
    fn a_cancelled_order_carries_the_key_asked_and_what_filled() {
        let order = ended(lookup_from_record(
            key(CID),
            &record("BTC", "canceled", "0.004"),
            Some(btc()),
        ));

        assert_eq!(order.key, key(CID), "the strategy asked with survives");
        assert_eq!(order.quantity, dec!(0.01));
        let InactiveOrderState::Cancelled(cancelled) = order.state else {
            panic!("expected cancelled, got {:?}", order.state);
        };
        assert_eq!(cancelled.id, OrderId::new("42"));
        assert_eq!(cancelled.filled_quantity, Some(dec!(0.006)));
    }

    /// A lookup of an order that filled in part and had the rest cancelled finds it ended
    /// cancelled with what filled, though `orderStatus` calls it `filled`.
    #[test]
    fn a_partly_filled_order_marked_filled_ends_cancelled_with_what_filled() {
        let order = ended(lookup_from_record(
            key(CID),
            &record("BTC", "filled", "0.004"),
            Some(btc()),
        ));

        assert_eq!(order.key, key(CID));
        assert_eq!(order.quantity, dec!(0.01));
        let InactiveOrderState::Cancelled(cancelled) = order.state else {
            panic!("expected cancelled, got {:?}", order.state);
        };
        assert_eq!(cancelled.id, OrderId::new("42"));
        assert_eq!(cancelled.filled_quantity, Some(dec!(0.006)));
    }

    /// A lookup of a `filled` order whose remaining size does not parse finds it ended, with its
    /// fill unknown, not still live.
    #[test]
    fn a_filled_order_with_an_unparseable_size_ends_with_its_fill_unknown() {
        let order = ended(lookup_from_record(
            key(CID),
            &record("BTC", "filled", "not a number"),
            Some(btc()),
        ));

        let InactiveOrderState::Cancelled(cancelled) = order.state else {
            panic!("expected cancelled, got {:?}", order.state);
        };
        assert_eq!(cancelled.filled_quantity, None);
    }

    #[test]
    fn each_way_an_order_ends_is_read() {
        let state = |status: &str| {
            ended(lookup_from_record(
                key(CID),
                &record("BTC", status, "0"),
                Some(btc()),
            ))
            .state
        };

        assert!(
            matches!(state("filled"), InactiveOrderState::FullyFilled(filled) if filled.filled_quantity == dec!(0.01))
        );
        assert!(matches!(
            state("marginCanceled"),
            InactiveOrderState::Cancelled(_)
        ));
        assert!(matches!(
            state("scheduledCancel"),
            InactiveOrderState::Cancelled(_)
        ));
        assert!(matches!(
            state("tickRejected"),
            InactiveOrderState::OpenFailed(OrderError::Rejected(ApiError::OrderRejected(_)))
        ));
        assert!(matches!(
            state("perpMarginRejected"),
            InactiveOrderState::OpenFailed(OrderError::Rejected(ApiError::BalanceInsufficient(
                None,
                _
            )))
        ));
    }

    #[test]
    fn a_live_or_unreadable_order_has_not_ended() {
        for status in ["open", "triggered", "aStatusAddedLater"] {
            let lookup = lookup_from_record(key(CID), &record("BTC", status, "0.01"), Some(btc()));
            assert!(matches!(lookup, OrderLookup::NotEnded), "{status}");
        }
    }

    /// A record of an order that replaced another carries what filled before the modify.
    #[test]
    fn a_looked_up_replacement_carries_its_fill() {
        let carried = CarriedFills::default();
        carried.carry(42, dec!(0.002));
        let Some(VenueOrderStatus::Live(order)) =
            status_from_record(key(CID), &record("BTC", "open", "0.004"), &carried)
        else {
            panic!("expected a live order");
        };
        assert_eq!(order.quantity, dec!(0.012));
        assert_eq!(order.state.filled_quantity, dec!(0.008));
    }

    /// A live order is reported in its state, under the key asked; a record that does not
    /// convert answers nothing.
    #[test]
    fn a_live_order_is_reported_live_in_its_state() {
        let Some(VenueOrderStatus::Live(order)) = status_from_record(
            key(CID),
            &record("BTC", "open", "0.004"),
            &CarriedFills::default(),
        ) else {
            panic!("expected a live order");
        };
        assert_eq!(order.key, key(CID));
        assert_eq!(order.quantity, dec!(0.01));
        assert_eq!(order.state.id.assigned(), Some(&OrderId::new("42")));
        assert_eq!(order.state.filled_quantity, dec!(0.006));

        assert!(
            status_from_record(
                key(CID),
                &record("BTC", "aStatusAddedLater", "0"),
                &CarriedFills::default(),
            )
            .is_none()
        );
    }

    /// A lookup reports the kind and time in force `orderStatus` records: a stop market order,
    /// with no limit price and, not triggered, no time in force; a limit order with its own.
    #[test]
    fn a_looked_up_order_carries_its_recorded_kind_and_time_in_force() {
        let mut stop = record_json("BTC", "open", "0.01", Some(CLOID));
        stop["order"]["orderType"] = "Stop Market".into();
        stop["order"]["triggerPx"] = "59000.0".into();
        let mut limit = record_json("BTC", "open", "0.01", Some(CLOID));
        limit["order"]["tif"] = "Gtc".into();

        let live = |record: serde_json::Value| {
            let record: OrderRecord = serde_json::from_value(record).unwrap();
            match status_from_record(key(CID), &record, &CarriedFills::default()) {
                Some(VenueOrderStatus::Live(order)) => order,
                other => panic!("expected a live order, got {other:?}"),
            }
        };

        let stop = live(stop);
        assert_eq!(
            stop.kind,
            crate::order::OrderKind::Stop {
                trigger_price: dec!(59000)
            }
        );
        assert_eq!(stop.price, None);
        assert_eq!(stop.time_in_force, crate::order::TimeInForce::Unreported);

        let limit = live(limit);
        assert_eq!(limit.kind, crate::order::OrderKind::Limit);
        assert_eq!(limit.price, Some(dec!(60000)));
        assert_eq!(
            limit.time_in_force,
            crate::order::TimeInForce::GoodUntilCancelled { post_only: false }
        );
    }

    #[test]
    fn an_order_on_another_instrument_is_unknown() {
        let eth = InstrumentNameExchange::new("ETH-USDC-PERP");
        let elsewhere = lookup_from_record(key(CID), &record("ETH", "canceled", "0"), Some(eth));
        let untraded = lookup_from_record(key(CID), &record("@107", "canceled", "0"), None);

        assert!(matches!(elsewhere, OrderLookup::Unknown));
        assert!(matches!(untraded, OrderLookup::Unknown));
    }

    /// A `frontendOpenOrders` row, without the order's terms.
    pub(in crate::client::hyperliquid) fn row(
        coin: &str,
        oid: u64,
        cloid: Option<&str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "coin": coin, "side": "B", "limitPx": "1.0", "sz": "1.0", "oid": oid,
            "timestamp": 1_790_000_000_000_u64, "origSz": "1.0", "cloid": cloid
        })
    }

    /// A server whose order was amended: it answers the first `orderStatus` with the order
    /// replaced, oid 42 on `coin`, as `canceled` with 0.006 of 0.01 filled, later ones with `then`,
    /// and `frontendOpenOrders` with `listed`.
    pub(in crate::client::hyperliquid) async fn amended_order_server(
        coin: &str,
        listed: serde_json::Value,
        then: serde_json::Value,
    ) -> MockServer {
        let replaced = serde_json::json!({
            "status": "order", "order": record_json(coin, "canceled", "0.004", Some(CLOID)),
        });
        let server = MockServer::start().await;
        let status = || Mock::given(body_string_contains("orderStatus"));
        let answer = |body| ResponseTemplate::new(200).set_body_json(body);
        status()
            .respond_with(answer(replaced))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
        status()
            .respond_with(answer(then))
            .with_priority(2)
            .mount(&server)
            .await;
        Mock::given(body_string_contains("frontendOpenOrders"))
            .respond_with(answer(listed))
            .mount(&server)
            .await;
        server
    }

    /// The type of each `orderStatus` and `frontendOpenOrders` request `server` was sent, in order.
    pub(in crate::client::hyperliquid) async fn lookups_sent(server: &MockServer) -> Vec<String> {
        let requests = server.received_requests().await.unwrap();
        requests
            .iter()
            .filter_map(|request| {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                body["type"].as_str().map(str::to_owned)
            })
            .filter(|kind| kind == "orderStatus" || kind == "frontendOpenOrders")
            .collect()
    }

    async fn find(server: &MockServer) -> Result<Option<FoundOrder>, UnindexedClientError> {
        let client = info_client_against(server.uri()).await;
        let cid = ClientOrderId::new(CID);
        let mut found = find_orders(&client, H160::zero(), [&cid]).await?;
        Ok(found.remove(&cid))
    }

    #[tokio::test]
    async fn an_order_found_cancelled_is_live_where_its_replacement_is_listed() {
        let server = amended_order_server(
            "BTC",
            serde_json::json!([row("BTC", 7, None), row("BTC", 43, Some(CLOID))]),
            serde_json::json!({"status": "unknownOid"}),
        )
        .await;

        let found = find(&server).await.unwrap();

        let Some(FoundOrder {
            source: OrderSource::Listing(row),
            replaced: Some(replaced),
        }) = found
        else {
            panic!("expected the replacement, got {found:?}");
        };
        assert_eq!((row.oid, replaced.update.order.oid), (43, 42));
        assert_eq!(
            lookups_sent(&server).await,
            ["orderStatus", "frontendOpenOrders"]
        );
    }

    /// Not listed, the order is asked about once more and that answer taken, whatever it is: its
    /// replacement ended between the first answer and the listing, or it had ended all along. The
    /// first answer is kept where it is of another order, the one replaced.
    #[tokio::test]
    async fn an_order_found_cancelled_and_not_listed_is_asked_about_once_more() {
        for (status, oid) in [
            ("filled", 43),
            ("canceled", 43),
            ("canceled", 42),
            ("open", 44),
        ] {
            let mut record = record_json("BTC", status, "0.0", Some(CLOID));
            record["order"]["oid"] = oid.into();
            // The order itself, listed from before it ended, is not a replacement.
            let server = amended_order_server(
                "BTC",
                serde_json::json!([row("BTC", 42, Some(CLOID))]),
                serde_json::json!({"status": "order", "order": record}),
            )
            .await;

            let found = find(&server).await.unwrap();

            let Some(FoundOrder {
                source: OrderSource::Record(record),
                replaced,
            }) = found
            else {
                panic!("expected a record, got {found:?}");
            };
            assert_eq!(record.update.status, status);
            assert_eq!(record.update.order.oid, oid);
            let replaced = replaced.map(|replaced| replaced.update.order.oid);
            assert_eq!(replaced, (oid != 42).then_some(42), "{status} {oid}");
            assert_eq!(
                lookups_sent(&server).await,
                ["orderStatus", "frontendOpenOrders", "orderStatus"]
            );
        }
    }

    #[tokio::test]
    async fn a_listing_that_fails_fails_the_lookup() {
        let server = amended_order_server(
            "BTC",
            serde_json::json!({"not": "a listing"}),
            serde_json::json!({"status": "unknownOid"}),
        )
        .await;

        assert!(find(&server).await.is_err(), "never read as ended");
    }

    #[tokio::test]
    async fn an_order_on_a_hip3_dex_is_listed_on_that_dex() {
        let server = amended_order_server(
            "xyz:TSLA",
            serde_json::json!([row("xyz:TSLA", 43, Some(CLOID))]),
            serde_json::json!({"status": "unknownOid"}),
        )
        .await;

        assert!(matches!(
            find(&server).await,
            Ok(Some(FoundOrder {
                source: OrderSource::Listing(_),
                ..
            }))
        ));
        let requests = server.received_requests().await.unwrap();
        let listing: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
        assert_eq!(listing["dex"], "xyz");
    }

    /// Orders found cancelled in one call share one listing, and each distinct one is asked about
    /// once before it and, when not listed, once after.
    #[tokio::test]
    async fn orders_found_cancelled_share_one_listing() {
        let server = MockServer::start().await;
        let cids: Vec<_> = (1_u128..=3)
            .map(|id| ClientOrderId::new(Uuid::from_u128(id).to_string()))
            .collect();
        for id in 1_u128..=3 {
            let cloid = format!("0x{id:032x}");
            let record = record_json("BTC", "canceled", "0.01", Some(&cloid));
            Mock::given(body_string_contains(&cloid))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"status": "order", "order": record})),
                )
                .mount(&server)
                .await;
        }
        let listed = row("BTC", 43, Some(&format!("0x{:032x}", 2)));
        Mock::given(body_string_contains("frontendOpenOrders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([listed])))
            .mount(&server)
            .await;
        let client = info_client_against(server.uri()).await;

        let asked = cids.iter().chain(&cids);
        let found = find_orders(&client, H160::zero(), asked).await.unwrap();

        let live = |cid| matches!(found[cid].source, OrderSource::Listing(_));
        assert_eq!(
            cids.iter().map(live).collect::<Vec<_>>(),
            [false, true, false]
        );
        let sent = lookups_sent(&server).await;
        assert_eq!(sent.len(), 6);
        assert_eq!(sent[3], "frontendOpenOrders");
    }

    #[test]
    fn only_a_record_cancelled_under_a_cloid_may_be_of_a_replaced_order() {
        for (status, cloid, expected) in [
            ("canceled", Some(CLOID), true),
            ("canceled", None, false),
            ("marginCanceled", Some(CLOID), false),
            ("filled", Some(CLOID), false),
            ("open", Some(CLOID), false),
        ] {
            let record = serde_json::from_value(record_json("BTC", status, "0.01", cloid)).unwrap();
            assert_eq!(may_be_replaced(&record), expected, "{status} {cloid:?}");
        }
    }

    #[test]
    fn a_replacement_shares_the_cloid_and_coin_under_another_oid() {
        let replaced = record("BTC", "canceled", "0.01");
        let other = "0x00000000000000000000000000000004";
        let shouted = CLOID.to_uppercase();
        for (coin, oid, cloid, expected) in [
            ("BTC", 43, Some(CLOID), true),
            ("BTC", 43, Some(shouted.as_str()), true),
            ("BTC", 42, Some(CLOID), false),
            ("ETH", 43, Some(CLOID), false),
            ("BTC", 43, Some(other), false),
            ("BTC", 43, None, false),
        ] {
            let row = open_order_row(coin, oid, cloid);
            assert_eq!(is_replacement(&row, &replaced), expected, "{row:?}");
        }
    }

    /// A replacement is live under its own oid, with what filled before the modify added: what
    /// the account stream learnt, else what the replaced order's record says, its own carried
    /// fill included.
    #[test]
    fn a_replacement_is_live_with_what_filled_before_the_modify() {
        let found = FoundOrder {
            source: OrderSource::Listing(open_order_row("BTC", 43, Some(CLOID))),
            replaced: Some(record("BTC", "canceled", "0.004")),
        };
        let nothing = CarriedFills::default();
        let earlier = CarriedFills::default();
        earlier.carry(42, dec!(0.5));
        let learnt = CarriedFills::default();
        learnt.carry(43, dec!(0.007));
        for (carried, filled) in [
            (nothing, dec!(0.006)),
            (earlier, dec!(0.506)),
            (learnt, dec!(0.007)),
        ] {
            let status = status_from_found(key(CID), &found, Some(btc()), &carried);
            let Some(VenueOrderStatus::Live(order)) = status else {
                panic!("expected a live order, got {status:?}");
            };
            assert_eq!(order.key, key(CID), "the strategy asked with survives");
            assert_eq!(order.state.id, VenueOrderId::Assigned(OrderId::new("43")));
            assert_eq!(order.state.filled_quantity, filled);
            assert_eq!(order.quantity, dec!(1) + filled);
            assert_eq!(carried.get(43), filled, "held for later reports");
        }

        let elsewhere = status_from_found(key(CID), &found, None, &CarriedFills::default());
        assert_eq!(elsewhere, Some(VenueOrderStatus::Unknown));
    }

    /// A replacement that ended before it could be listed ended with what the order it replaced
    /// had filled, though its own record leaves that out. An order that replaced none has only
    /// its own.
    #[tokio::test]
    async fn a_replacement_that_ends_during_the_lookup_keeps_the_fill_before_the_modify() {
        for (oid, left, filled) in [(43, "0.0", dec!(0.016)), (42, "0.004", dec!(0.006))] {
            let mut record = record_json("BTC", "filled", left, Some(CLOID));
            record["order"]["oid"] = oid.into();
            let server = amended_order_server(
                "BTC",
                serde_json::json!([]),
                serde_json::json!({"status": "order", "order": record}),
            )
            .await;
            let found = find(&server).await.unwrap().unwrap();

            let carried = CarriedFills::default();
            let status = status_from_found(key(CID), &found, Some(btc()), &carried);

            let Some(VenueOrderStatus::Ended(order)) = status else {
                panic!("expected an ended order, got {status:?}");
            };
            let ended_filled = match order.state {
                InactiveOrderState::FullyFilled(ended) => Some(ended.filled_quantity),
                InactiveOrderState::Cancelled(ended) => ended.filled_quantity,
                other => panic!("unexpected end {other:?}"),
            };
            assert_eq!(ended_filled, Some(filled), "{oid}");
        }
    }

    /// A replacement whose row does not convert is not an answer, so never an end.
    #[test]
    fn a_replacement_that_does_not_convert_gives_no_status() {
        let mut row = open_order_row("BTC", 43, Some(CLOID));
        row.sz = "not a number".to_owned();
        let found = FoundOrder {
            source: OrderSource::Listing(row),
            replaced: Some(record("BTC", "canceled", "0.01")),
        };
        let status = status_from_found(key(CID), &found, Some(btc()), &CarriedFills::default());
        assert_eq!(status, None);
    }

    fn open_order_row(coin: &str, oid: u64, cloid: Option<&str>) -> OpenOrder {
        serde_json::from_value(row(coin, oid, cloid)).unwrap()
    }

    #[test]
    fn a_listing_names_the_orders_on_the_instruments_asked_about() {
        let rows = [
            open_order_row("BTC", 1, Some(CLOID)),
            open_order_row("BTC", 2, None),
            open_order_row("BTC", 3, Some("0xnot-a-cloid")),
            open_order_row("ETH", 4, Some("0x00000000000000000000000000000004")),
            open_order_row("@107", 5, None),
        ];
        let to_instrument = |coin: &str| {
            (!coin.starts_with('@'))
                .then(|| InstrumentNameExchange::new(format!("{coin}-USDC-PERP")))
        };

        let listed = listed_cids(&rows, &[btc()], to_instrument);

        let expected: FnvHashSet<_> = [ClientOrderId::new(CID), ClientOrderId::new("2")]
            .into_iter()
            .collect();
        assert_eq!(listed, expected);
    }

    fn notified(reconnected: &Notify) -> bool {
        reconnected.notified().now_or_never().is_some()
    }

    #[test]
    fn only_a_fills_snapshot_after_a_drop_is_a_reconnect() {
        let reconnected = Arc::new(Notify::new());
        let mut watch = ReconnectWatch::new(reconnected.clone());

        watch.fills_sent(Some(true));
        assert!(
            !notified(&reconnected),
            "the snapshot opening the first subscription"
        );

        watch.dropped();
        watch.dropped();
        watch.fills_sent(None);
        watch.fills_sent(Some(false));
        assert!(
            !notified(&reconnected),
            "live fills are not a resubscription"
        );

        watch.fills_sent(Some(true));
        assert!(notified(&reconnected));

        watch.fills_sent(Some(true));
        assert!(
            !notified(&reconnected),
            "one reconnect wakes the check once"
        );
    }

    fn open() -> Open {
        Open {
            id: VenueOrderId::Assigned(OrderId::new("42")),
            time_exchange: Timestamp::now(),
            filled_quantity: dec!(0),
        }
    }

    #[test]
    fn an_order_the_stream_reports_ending_is_no_longer_held() {
        let known = KnownLiveOrders::shared(ExchangeId::HyperliquidPerp);
        known.lock().live(
            &key(CID),
            dec!(0.01),
            crate::order::OrderKind::Limit,
            &open(),
        );
        let (tx, mut rx) = mpsc::unbounded_channel();
        let ended = record("BTC", "canceled", "0.01");
        let event = super::super::common::order_update_to_account_event(
            &ended.update,
            ExchangeId::HyperliquidPerp,
            btc(),
        )
        .unwrap();

        assert!(send_observed(&known, &tx, event));

        assert!(!known.lock().contains(&ClientOrderId::new(CID)));
        assert!(rx.try_recv().is_ok());
    }

    /// A snapshot's open orders are held as live, and the orders it reports ended are not.
    #[test]
    fn a_snapshot_holds_its_open_orders_as_live() {
        const ENDED: &str = "0f0e0d0c-0b0a-4908-8706-050403020100";
        let order = |cid: &str, state: crate::order::state::UnindexedOrderState| {
            OrderReport::state_only(Order {
                key: key(cid),
                side: rustrade_instrument::Side::Buy,
                price: Some(dec!(60000)),
                quantity: dec!(0.01),
                kind: crate::order::OrderKind::Limit,
                time_in_force: crate::order::TimeInForce::GoodUntilCancelled { post_only: false },
                state,
            })
        };
        let cancelled = InactiveOrderState::Cancelled(crate::order::state::Cancelled::new(
            OrderId::new("43"),
            Timestamp::now(),
            Some(dec!(0)),
        ));
        let snapshot = crate::AccountSnapshot::new(
            ExchangeId::HyperliquidPerp,
            Vec::new(),
            vec![crate::InstrumentAccountSnapshot::new(
                btc(),
                vec![
                    order(CID, OrderState::active(open())),
                    order(ENDED, OrderState::inactive(cancelled)),
                ],
                true,
                crate::position::PositionReport::Unreported,
                None,
            )],
        );
        let known = KnownLiveOrders::shared(ExchangeId::HyperliquidPerp);

        remember_snapshot(&known, &snapshot);

        let known = known.lock();
        assert!(known.contains(&ClientOrderId::new(CID)));
        assert!(!known.contains(&ClientOrderId::new(ENDED)));
    }

    /// Run the check task with a listing that lists nothing and a lookup that finds each order
    /// cancelled, holding one order on BTC.
    fn spawn_checks() -> (
        SharedKnownLiveOrders,
        Arc<Notify>,
        CancellationToken,
        mpsc::UnboundedReceiver<UnindexedAccountEvent>,
    ) {
        let known = KnownLiveOrders::shared(ExchangeId::HyperliquidPerp);
        known.lock().live(
            &key(CID),
            dec!(0.01),
            crate::order::OrderKind::Limit,
            &open(),
        );
        let reconnected = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let (tx, rx) = mpsc::unbounded_channel();
        spawn_order_checks(
            ExchangeId::HyperliquidPerp,
            known.clone(),
            reconnected.clone(),
            cancel.clone(),
            tx,
            |_| async { Ok(FnvHashSet::default()) },
            |key: UnindexedOrderKey| async move {
                Ok(lookup_from_record(
                    key,
                    &record("BTC", "canceled", "0.01"),
                    Some(btc()),
                ))
            },
        );
        (known, reconnected, cancel, rx)
    }

    #[tokio::test]
    async fn a_reconnect_reports_how_a_held_order_ended() {
        let (known, reconnected, _cancel, mut rx) = spawn_checks();

        tokio::task::yield_now().await;
        assert!(
            rx.try_recv().is_err(),
            "nothing is checked before a reconnect"
        );

        reconnected.notify_one();
        let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();

        let AccountEventKind::OrderSnapshot(Snapshot(order)) = event.kind else {
            panic!("expected an order snapshot, got {:?}", event.kind);
        };
        // A reconnect asks under the strategy venues do not record.
        let held = OrderKey {
            strategy: StrategyId::unknown(),
            ..key(CID)
        };
        assert_eq!(order.order.key, held);
        assert!(matches!(
            order.order.state,
            OrderState::Inactive(InactiveOrderState::Cancelled(_))
        ));
        assert!(!known.lock().contains(&ClientOrderId::new(CID)));
    }

    #[tokio::test]
    async fn a_cancelled_task_checks_nothing() {
        let (known, reconnected, cancel, mut rx) = spawn_checks();

        cancel.cancel();
        tokio::task::yield_now().await;
        reconnected.notify_one();
        tokio::task::yield_now().await;

        assert!(
            rx.recv().await.is_none(),
            "the task has ended and dropped its sender"
        );
        assert!(known.lock().contains(&ClientOrderId::new(CID)));
    }
}
