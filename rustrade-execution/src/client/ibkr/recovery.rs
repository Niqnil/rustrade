//! Fill recovery across `ibapi`'s internal transport reconnect.
//!
//! When the socket to TWS/Gateway drops, `ibapi` reconnects it by itself. The order update stream
//! that [`account_stream`](crate::client::ExecutionClient::account_stream) reads stays registered
//! across that, so it neither errors nor ends. Whatever TWS sent while the socket was down is
//! simply never delivered. The same holds, from this client's point of view, while TWS itself has
//! lost its link to IB's servers (notice 1100).
//!
//! A watcher thread next to the stream worker closes that gap for fills:
//!
//! 1. It samples [`Client::is_connected`] and drains the globally routed notice stream every
//!    [`POLL_INTERVAL`], estimating when a gap started ([`GapTracker`]). The gap is placed on IB's
//!    clock, as a [`VenueClock`] estimates it from the times IB stamped on the executions the
//!    stream delivered, so a host clock ahead of IB's does not start it after the fills IB
//!    stamped during the outage.
//! 2. When the gap closes, meaning a gap `ibapi` reports on the notice stream (its socket
//!    reconnect) or TWS's 1101/1102, it asks TWS for the last seven days of executions and keeps
//!    those from the start of the gap on ([`RecoveredFills`]).
//! 3. It emits them through the stream's [`EventSink`], which drops every trade already delivered
//!    and reports a correction as one.
//!
//! 4. It then checks how the orders it holds as live ([`KnownLiveOrders`]) ended during the gap:
//!    it lists the open orders once and looks up each held order the listing no longer shows in
//!    IB's completed orders ([`recover_ended_orders`]), reporting each that ended as an
//!    [`AccountEventKind::OrderSnapshot`]. A check that fails is retried on a backoff.
//!
//! When fill recovery keeps failing, the watcher reports the gap as
//! [`AccountEventKind::FillRecoveryGaveUp`] and goes on, with the order check, and with the next
//! gap.
//!
//! The watcher also ends the stream when the client shuts down for good. `ibapi` never closes the
//! order update stream, so the reader cannot see that happen, but it does close every notice
//! stream.

use super::{
    ListingLock,
    clock::OrderClock,
    ended_orders::{EarlierCompletions, EndedOrderReader, release_ended},
    execution::{
        ExecutionBuffer, ExecutionRevision, ExecutionScope, executions_filter,
        executions_held_since, revision_of,
    },
    listed_cids,
    order::{OrderIdMap, PendingCancels},
    resolve_execution,
};
use crate::{
    AccountEventKind, UnindexedAccountEvent,
    client::{
        dedup::{DEDUP_CACHE_SIZE, SharedDedupCache, dedup_key_from_event, is_duplicate},
        order_recovery::{
            EventSender, KnownLiveOrders, NoPendingFills, OpenListing, OrderLookup,
            SharedKnownLiveOrders, UncheckedOrders, recover_ended_orders,
        },
        venue_clock::{HostMoment, VenueClock},
    },
    emit_stream_terminated,
    error::{StreamTerminationReason, UnindexedClientError},
    fill_recovery::{FillRecoveryFailure, FillRecoveryGap, FillRecoveryScope},
    order::id::ClientOrderId,
    trade::{Trade, TradeAmendment, TradeAmendmentKind, TradeId, TradeOrigin},
};
use fnv::FnvHashSet;
use ibapi::{
    client::blocking::{Client, NoticeStream, Subscription},
    notices::NoticeEvent,
    orders::{ExecutionData, ExecutionFilter, Executions},
    subscriptions::SubscriptionItem,
};
use jiff::{SignedDuration, Timestamp, tz::TimeZone};
use lru::LruCache;
use parking_lot::Mutex;
use rustrade_instrument::{
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    ibkr::{
        ContractRegistry,
        codes::{LINK_LOST, LINK_RESTORED_DATA_KEPT, LINK_RESTORED_DATA_LOST},
    },
    instrument::name::InstrumentNameExchange,
};
use smol_str::SmolStr;
use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tracing::{debug, error, info, trace, warn};

/// How many executions an [`EventSink`] remembers the latest delivered revision of: as many as
/// the dedup cache remembers fills.
const REVISIONS_REMEMBERED: NonZeroUsize = match NonZeroUsize::new(DEDUP_CACHE_SIZE) {
    Some(capacity) => capacity,
    None => panic!("the dedup cache size is non-zero"),
};

/// How often the watcher samples the transport state and drains notices.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Why the account stream ends when `ibapi` shuts the client down for good.
pub(super) const CLIENT_SHUT_DOWN: &str = "IBKR client shut down: ibapi gave up reconnecting \
     to TWS/Gateway, the client was disconnected, or TWS/Gateway ended the API session";

/// How far before the estimated start of a gap recovery reaches back.
///
/// The start is taken from the last sample that saw the transport connected, or from the notice
/// that announced the gap, so it can be late by a poll interval plus scheduling delay. IB's
/// execution timestamps have whole-second resolution and come from IB's clock, not this host's.
/// The margin covers all of that. Executions it reaches that the stream already delivered are
/// dropped by the [`EventSink`].
const RECOVERY_LOOKBACK: SignedDuration = SignedDuration::from_secs(30);

/// Upper bound on reading one recovery's executions from TWS. Read in slices of [`POLL_INTERVAL`],
/// so a consumer that goes meanwhile is noticed within one.
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Recovery attempts that may fail, for a reason other than the transport dropping again, before
/// the gap is given up and reported as [`AccountEventKind::FillRecoveryGaveUp`].
const MAX_RECOVERY_FAILURES: u32 = 3;

/// What a globally routed notice says about event delivery to this client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConnectivityNotice {
    /// Events may stop reaching this client from now on.
    Lost,
    /// Events reach this client again. Anything missed since the gap began needs recovering.
    Restored,
}

/// Classify a notice code, or `None` for one that says nothing about event delivery.
pub(super) fn classify_notice(code: i32) -> Option<ConnectivityNotice> {
    match code {
        LINK_LOST => Some(ConnectivityNotice::Lost),
        LINK_RESTORED_DATA_LOST | LINK_RESTORED_DATA_KEPT => Some(ConnectivityNotice::Restored),
        _ => None,
    }
}

/// Classify a notice stream event, or `None` for one that says nothing about event delivery.
///
/// A notice is classified by its code ([`classify_notice`]). A gap in the notice stream is a
/// restoration: `ibapi` reports its socket reconnect as one, and any other gap means notices were
/// lost, so a gap in delivery may have gone unseen. A frame `ibapi` could not deliver says nothing.
pub(super) fn classify_event(event: &NoticeEvent) -> Option<ConnectivityNotice> {
    match event {
        NoticeEvent::Notice(notice) => classify_notice(notice.code),
        NoticeEvent::Gap(_) => Some(ConnectivityNotice::Restored),
        NoticeEvent::DroppedFrame(_) => None,
    }
}

/// Whether `execution` answers an executions request, rather than reporting a fill as it happens.
///
/// TWS tags a live execution with request id `-1`. `ibapi` numbers its own requests upward from
/// 1,500,000,000. Before 6.0, `ibapi` also copied every execution of this client's orders it
/// received to the order update stream, including those answering
/// [`ExecutionClient::fetch_trades`](crate::client::ExecutionClient::fetch_trades) and fill
/// recovery, so each such call replayed every execution in its span onto the stream. `ibapi` 6
/// delivers those answers only to their request; the stream worker still skips any execution
/// this matches, so one never reaches the stream twice.
pub(super) fn is_replayed_execution(execution: &ExecutionData) -> bool {
    execution.request_id > 0
}

/// Tracks gaps in event delivery and when recovering one is due.
///
/// Pure bookkeeping, fed by the watcher loop, so every transition can be tested without TWS.
#[derive(Debug)]
pub(super) struct GapTracker {
    /// The last sample that saw the transport connected.
    last_connected: HostMoment,
    /// The estimated start of the earliest gap not yet recovered, on this host.
    gap_start: Option<HostMoment>,
    /// A sample saw the transport disconnected, and no connected sample has followed yet.
    transport_down: bool,
    /// Delivery was restored after `gap_start`, so recovery can run.
    recovery_due: bool,
    /// Consecutive recovery attempts that failed for a reason other than transport loss.
    failures: u32,
}

impl GapTracker {
    pub(super) fn new(now: HostMoment) -> Self {
        Self {
            last_connected: now,
            gap_start: None,
            transport_down: false,
            recovery_due: false,
            failures: 0,
        }
    }

    /// Record one sample of the transport state.
    ///
    /// A disconnected sample opens a gap at the last connected sample, since the drop happened
    /// somewhere between the two. A gap already open keeps its earlier start. The first connected
    /// sample after a disconnected one makes recovery due, so recovery does not hinge on the
    /// reconnect notice alone.
    pub(super) fn observe_connection(&mut self, connected: bool, now: HostMoment) {
        if connected {
            if std::mem::take(&mut self.transport_down) {
                self.recovery_due = true;
            }
            self.last_connected = now;
        } else {
            self.transport_down = true;
            self.gap_start.get_or_insert(self.last_connected);
        }
    }

    /// Record a connectivity notice read at `now`.
    ///
    /// A restoration with no gap on record still makes recovery due, starting at `now`: a drop
    /// and reconnect that both fall between two samples leave no disconnected sample behind.
    pub(super) fn observe_notice(&mut self, notice: ConnectivityNotice, now: HostMoment) {
        self.gap_start.get_or_insert(now);
        if notice == ConnectivityNotice::Restored {
            self.recovery_due = true;
        }
    }

    /// The instant to recover executions from, if recovery is due and the transport is up:
    /// [`RECOVERY_LOOKBACK`] before IB's time at the gap's start, as the clock `venue` returns
    /// estimates it, or this host's time then if that is earlier ([`VenueClock::span_start`]).
    /// Before the stream has delivered an execution IB stamped, from this host's time. `venue` is
    /// called only when recovery is due, as it reads a clock another thread shares.
    pub(super) fn recovery_floor(
        &self,
        connected: bool,
        venue: impl FnOnce() -> VenueClock,
    ) -> Option<Timestamp> {
        if !(self.recovery_due && connected) {
            return None;
        }
        self.gap_start.map(|start| {
            venue()
                .span_start(start)
                .unwrap_or(start.time)
                .checked_sub(RECOVERY_LOOKBACK)
                .unwrap_or(Timestamp::MIN)
        })
    }

    /// Where the gap open at `now` ends: the later of this host's and IB's time at `now`, as
    /// `venue` estimates it, or the gap's start counted on to `now` on tokio's clock
    /// ([`VenueClock::span_end`]). `None` without a gap open.
    pub(super) fn gap_end(&self, venue: &VenueClock, now: HostMoment) -> Option<Timestamp> {
        self.gap_start.map(|start| venue.span_end(start, now))
    }

    /// The gap was recovered.
    pub(super) fn recovered(&mut self) {
        self.gap_start = None;
        self.recovery_due = false;
        self.failures = 0;
    }

    /// A recovery attempt failed. Returns `true` when recovery should be abandoned.
    ///
    /// A transport loss is not counted. The transport dropped again, the gap stays open from its
    /// original start, and recovery runs again once the transport is back.
    pub(super) fn recovery_failed(&mut self, transport_lost: bool) -> bool {
        if transport_lost {
            return false;
        }
        self.failures += 1;
        self.failures >= MAX_RECOVERY_FAILURES
    }
}

/// The account stream's sending half, shared by the order-stream worker and the recovery watcher.
///
/// Sending and ending the stream go through one lock. So once [`terminate`](Self::terminate) has
/// emitted `StreamTerminated`, nothing can follow it, whichever thread sends next. Trades pass
/// through a dedup cache, so a fill that recovery reads again is delivered once, and a correction
/// is reported as one (see [`send_execution`](Self::send_execution)). Each event sent teaches the
/// client's [`KnownLiveOrders`] what it says about an order.
#[derive(Debug, Clone)]
pub(super) struct EventSink {
    tx: Arc<Mutex<Option<mpsc::UnboundedSender<UnindexedAccountEvent>>>>,
    dedup: SharedDedupCache,
    /// The latest revision delivered of each execution, by [`ExecutionRevision::execution`].
    /// Bounded like the dedup cache, so it forgets the oldest execution rather than grow.
    ///
    /// Lock order: `revisions`, then `known`, then `tx`; `dedup`, `venue` and `clock` are each
    /// taken and released on their own. Nothing takes `revisions` while holding another, nor
    /// `known` while holding `tx`.
    revisions: Arc<Mutex<LruCache<SmolStr, DeliveredRevision>>>,
    /// The orders the client holds as live. Held across each send of an event it learns from,
    /// as the order check holds it across its own, so an order this stream reports ending and
    /// the check reach the consumer in the order they were decided, and the order is reported
    /// once.
    known: SharedKnownLiveOrders,
    /// IB's clock, from the times IB stamped on the executions the stream delivered. Taken and
    /// released on its own.
    venue: Arc<Mutex<VenueClock>>,
    /// The client's order clock, which stamps a correction as it stamps the client's order
    /// reports: IB gives a correction no time. Taken and released on its own.
    clock: OrderClock,
}

/// The latest revision of an execution an [`EventSink`] delivered.
#[derive(Debug)]
struct DeliveredRevision {
    revision: u32,
    id: TradeId,
    /// The origin it was delivered with, which a correction keeps.
    origin: TradeOrigin,
}

impl EventSink {
    pub(super) fn new(
        tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
        dedup: SharedDedupCache,
        known: SharedKnownLiveOrders,
        clock: OrderClock,
    ) -> Self {
        Self {
            tx: Arc::new(Mutex::new(Some(tx))),
            dedup,
            revisions: Arc::new(Mutex::new(LruCache::new(REVISIONS_REMEMBERED))),
            known,
            venue: Arc::new(Mutex::new(VenueClock::new())),
            clock,
        }
    }

    /// Record `time`, which IB stamped on an execution the stream received just now, in the
    /// stream's clock. Only a time IB stamped: one this host filled in would read as an IB clock
    /// as far off as this host's.
    pub(super) fn observe_stamp(&self, time: Timestamp) {
        self.venue.lock().observe(time, tokio::time::Instant::now());
    }

    /// IB's clock, as the executions the stream delivered show it.
    pub(super) fn venue_clock(&self) -> VenueClock {
        *self.venue.lock()
    }

    /// Send `event`, having learnt from it what [`KnownLiveOrders`] learns. Returns `false` once
    /// the stream has ended or the consumer has gone.
    pub(super) fn send(&self, event: UnindexedAccountEvent) -> bool {
        let known = KnownLiveOrders::observes(&event.kind).then(|| {
            let mut known = self.known.lock();
            known.observe(&event);
            known
        });
        let sent = self.send_event(event);
        drop(known);
        sent
    }

    /// Send `trade`, an execution completed by its commission report, unless it or a later
    /// revision of it was already delivered. Returns `false` once the stream has ended or the
    /// consumer has gone.
    ///
    /// A correction (see [`ExecutionRevision`]) is sent as [`AccountEventKind::TradeAmended`],
    /// [`Corrected`](TradeAmendmentKind::Corrected) with `trade` as the replacement, stamped by
    /// the client's [`OrderClock`] since IB gives a correction no time. It names as
    /// the original the latest revision this stream delivered. When it delivered none, because
    /// the execution predates the stream or has dropped out of what this sink remembers, it names
    /// the revision the correction's id says it corrects. Recovery passes an execution ahead of
    /// its corrections, so an original that fell in a gap is still delivered first.
    ///
    /// A correction this stream reports as an [`Order`](TradeOrigin::Order) fill takes the origin
    /// the revision it corrects was delivered with: a corrected liquidation is still one, whether
    /// or not IB repeats the flag on the correction.
    pub(super) fn send_execution(
        &self,
        mut trade: Trade<AssetNameExchange, InstrumentNameExchange>,
    ) -> bool {
        let Some(revision) = ExecutionRevision::parse(&trade.id.0) else {
            return self.send_trade(trade);
        };
        let execution = SmolStr::new(revision.execution);
        let number = revision.revision;

        // Held through the send, so the stream worker and the recovery watcher cannot interleave
        // two revisions of one execution.
        let mut revisions = self.revisions.lock();
        let original = match revisions.peek(&execution) {
            Some(delivered) if delivered.revision >= number => {
                trace!(
                    exec_id = %trade.id,
                    delivered = %delivered.id,
                    "IBKR execution already delivered at this revision or a later one, skipping"
                );
                return true;
            }
            Some(delivered) => {
                if trade.origin == TradeOrigin::Order {
                    trade.origin = delivered.origin;
                }
                Some(delivered.id.clone())
            }
            None => revision.previous_id(),
        };
        let id = trade.id.clone();
        let origin = trade.origin;
        let sent = match original {
            None => self.send_trade(trade),
            Some(original) => {
                debug!(%original, correction = %id, "IBKR execution corrected, reporting it");
                self.send(UnindexedAccountEvent {
                    exchange: ExchangeId::Ibkr,
                    kind: AccountEventKind::TradeAmended(TradeAmendment::new(
                        trade.instrument.clone(),
                        trade.order_id.clone(),
                        // IB does not say when it corrected the execution.
                        self.clock.now(),
                        Some(original),
                        TradeAmendmentKind::Corrected { replacement: trade },
                    )),
                })
            }
        };
        if sent {
            revisions.put(
                execution,
                DeliveredRevision {
                    revision: number,
                    id,
                    origin,
                },
            );
        }
        sent
    }

    /// Send `trade` unless it was already delivered. Returns `false` once the stream has ended or
    /// the consumer has gone.
    fn send_trade(&self, trade: Trade<AssetNameExchange, InstrumentNameExchange>) -> bool {
        let event = UnindexedAccountEvent {
            exchange: ExchangeId::Ibkr,
            kind: AccountEventKind::Trade(trade),
        };
        if let Some(key) = dedup_key_from_event(&event)
            && is_duplicate(&self.dedup, key)
        {
            trace!("IBKR dedup: skipping trade already delivered");
            return true;
        }
        self.send(event)
    }

    /// Emit `StreamTerminated` with `reason` and end the stream, unless it has already ended.
    pub(super) fn terminate(&self, reason: StreamTerminationReason) {
        if let Some(tx) = self.tx.lock().take() {
            emit_stream_terminated(&tx, ExchangeId::Ibkr, reason);
        }
    }

    /// Whether the stream is still open and its consumer still reading.
    pub(super) fn is_open(&self) -> bool {
        self.tx.lock().as_ref().is_some_and(|tx| !tx.is_closed())
    }
}

/// The order check sends what it learns through the sink as it is, under the [`KnownLiveOrders`]
/// lock it already holds.
impl EventSender for EventSink {
    fn send_event(&self, event: UnindexedAccountEvent) -> bool {
        self.tx
            .lock()
            .as_ref()
            .is_some_and(|tx| tx.send(event).is_ok())
    }
}

/// Why a recovery attempt failed.
#[derive(Debug, thiserror::Error)]
pub(super) enum RecoveryError {
    #[error("executions request failed: {0}")]
    Ibapi(#[source] ibapi::Error),
    /// The executions did not all arrive within the read's timeout, which this holds.
    #[error("executions request did not complete within {}s", .0.as_secs())]
    TimedOut(Duration),
    /// The stream ended, or its consumer went, while recovery was reading.
    #[error("account stream ended during recovery")]
    StreamClosed,
}

impl RecoveryError {
    fn is_transport_loss(&self) -> bool {
        matches!(self, Self::Ibapi(e) if super::is_transport_loss(e))
    }

    /// How [`AccountEventKind::FillRecoveryGaveUp`] states this failure.
    fn failure(&self) -> FillRecoveryFailure {
        match self {
            Self::TimedOut(timeout) => FillRecoveryFailure::TimedOut {
                timeout_secs: timeout.as_secs(),
            },
            Self::Ibapi(_) | Self::StreamClosed => FillRecoveryFailure::Request(self.to_string()),
        }
    }
}

/// Turns what one executions request returns into the trades of a gap.
///
/// Keeps executions from `floor` on, that `scope` reports, in contracts this client registered,
/// and pairs each with its commission report as the stream worker does.
pub(super) struct RecoveredFills<'a> {
    floor: Timestamp,
    scope: ExecutionScope,
    contracts: &'a ContractRegistry,
    /// The gateway's zone, for an execution time that names none.
    session_zone: Option<TimeZone>,
    awaiting_commission: ExecutionBuffer,
    trades: Vec<Trade<AssetNameExchange, InstrumentNameExchange>>,
    /// Executions kept although their timestamp did not parse.
    unparseable: usize,
}

impl<'a> RecoveredFills<'a> {
    pub(super) fn new(
        floor: Timestamp,
        scope: ExecutionScope,
        contracts: &'a ContractRegistry,
        session_zone: Option<TimeZone>,
    ) -> Self {
        Self {
            floor,
            scope,
            contracts,
            session_zone,
            awaiting_commission: ExecutionBuffer::new(),
            trades: Vec::new(),
            unparseable: 0,
        }
    }

    pub(super) fn push(&mut self, item: Executions) {
        match item {
            Executions::ExecutionData(execution) => {
                // An execution whose time does not read (an unknown zone, a local time in a
                // skipped hour, or a format change) is kept: dropping it could lose a fill from
                // the gap, while keeping one the stream already delivered costs nothing past the
                // dedup cache.
                let time = super::execution::parse_ib_timestamp(
                    &execution.execution.time,
                    self.session_zone.as_ref(),
                );
                match time {
                    Some(time) if time < self.floor => return,
                    Some(_) => {}
                    None => {
                        debug!(
                            exec_id = %execution.execution.execution_id,
                            time = %execution.execution.time,
                            "Unparseable timestamp in recovered execution, keeping it"
                        );
                        self.unparseable += 1;
                    }
                }
                if let Some(resolved) =
                    resolve_execution(&execution, self.scope, self.contracts, time)
                {
                    self.awaiting_commission.add_execution(execution, resolved);
                }
            }
            Executions::CommissionAndFeesReport(report) => {
                if let Some(trade) = self.awaiting_commission.complete_with_commission(&report) {
                    self.trades.push(trade);
                }
            }
        }
    }

    /// The recovered trades, each execution ahead of its corrections. Executions still without a
    /// commission report move to `pending`, the stream's own buffer, where a report arriving on
    /// the stream later completes them.
    ///
    /// The trades are ordered by revision, then by arrival. An execution IB has not corrected is
    /// revision `01`, so in practice only the corrections move: to the end, after every original
    /// in the gap, rather than among them in time order.
    pub(super) fn finish(
        self,
        pending: &ExecutionBuffer,
    ) -> Vec<Trade<AssetNameExchange, InstrumentNameExchange>> {
        if self.unparseable > 0 {
            warn!(
                count = self.unparseable,
                "Recovered IBKR executions with unparseable timestamps were kept regardless of \
                 the recovery window"
            );
        }
        let moved = self.awaiting_commission.drain_into(pending);
        if moved > 0 {
            warn!(
                count = moved,
                "Recovered IBKR executions arrived without a commission report; they are \
                 delivered only if the report reaches the account stream later"
            );
        }
        let mut trades = self.trades;
        // Stable, so the executions of each revision keep the order they arrived in.
        trades.sort_by_cached_key(|trade| revision_of(&trade.id));
        trades
    }
}

/// The part of a gap from `floor` that a read at `now` surely does not reach back to, as a gap
/// to report, if any. The read succeeded, so the fills it lists are sent either way, but those
/// before the start of IB's retention may be missing from it.
fn retention_gap(
    floor: Timestamp,
    now: Timestamp,
) -> Option<FillRecoveryGap<InstrumentNameExchange>> {
    let held_since = executions_held_since(floor, now)?;
    Some(FillRecoveryGap::new(
        FillRecoveryScope::AllInstruments,
        floor,
        (held_since - SignedDuration::from_millis(1)).max(floor),
        1,
        FillRecoveryFailure::VenueRetention { held_since },
    ))
}

/// Send the gap [`retention_gap`] finds, if any. Returns `false` once the stream has ended or the
/// consumer has gone.
fn report_retention_gap(sink: &EventSink, floor: Timestamp, now: Timestamp) -> bool {
    retention_gap(floor, now).is_none_or(|gap| {
        warn!(
            since = %gap.start,
            until = %gap.end,
            "Part of the IBKR fill gap is older than IB holds executions for and cannot be \
             recovered: reconcile it from another source"
        );
        sink.send(UnindexedAccountEvent::new(
            ExchangeId::Ibkr,
            AccountEventKind::FillRecoveryGaveUp(gap),
        ))
    })
}

/// Where [`recover_fills`] reads executions from: TWS, through `ibapi`'s client, or a scripted
/// source in tests.
trait ExecutionSource {
    /// Request the executions `filter` selects.
    fn executions(&self, filter: ExecutionFilter) -> Result<impl ExecutionReplies, ibapi::Error>;
}

/// The replies to one executions request.
trait ExecutionReplies {
    /// The next reply, waiting at most `timeout`. As with `ibapi`'s
    /// [`Subscription::next_timeout`], `None` means either the end marker or that the time ran
    /// out.
    fn next_timeout(
        &self,
        timeout: Duration,
    ) -> Option<Result<SubscriptionItem<Executions>, ibapi::Error>>;
}

impl ExecutionSource for Client {
    fn executions(&self, filter: ExecutionFilter) -> Result<impl ExecutionReplies, ibapi::Error> {
        Client::executions(self, filter)
    }
}

impl ExecutionReplies for Subscription<Executions> {
    fn next_timeout(
        &self,
        timeout: Duration,
    ) -> Option<Result<SubscriptionItem<Executions>, ibapi::Error>> {
        Subscription::next_timeout(self, timeout)
    }
}

/// Ask `source` for the last [`EXECUTION_DAYS`](super::execution::EXECUTION_DAYS) days of
/// executions and return the fills `fills` keeps, within `timeout` (the watcher's is
/// [`RECOVERY_TIMEOUT`]).
fn recover_fills(
    source: &impl ExecutionSource,
    mut fills: RecoveredFills<'_>,
    pending: &ExecutionBuffer,
    sink: &EventSink,
    timeout: Duration,
) -> Result<Vec<Trade<AssetNameExchange, InstrumentNameExchange>>, RecoveryError> {
    // A day count and nothing else, since with none TWS lists only the current day's executions
    // and a gap across its midnight would lose the fills before it. Not on time: TWS reads
    // `ExecutionFilter::time` in a zone of its own choosing, so `RecoveredFills` applies the
    // window. Not on the client either: `scope` reports a liquidation of another client's order whatever it is set
    // to, so which executions are reported is decided by `ExecutionScope::classify`.
    let subscription = source
        .executions(executions_filter())
        .map_err(RecoveryError::Ibapi)?;
    let deadline = Instant::now() + timeout;

    loop {
        if !sink.is_open() {
            return Err(RecoveryError::StreamClosed);
        }
        let slice = deadline
            .saturating_duration_since(Instant::now())
            .min(POLL_INTERVAL);
        let waited = Instant::now();
        match subscription.next_timeout(slice) {
            Some(Ok(SubscriptionItem::Data(item))) => fills.push(item),
            Some(Ok(SubscriptionItem::Notice(notice))) => {
                debug!(%notice, "Notice during IBKR fill recovery");
            }
            // The answer lost items, so it is incomplete: fail the attempt, to be tried again.
            Some(Ok(SubscriptionItem::Gap(gap))) => {
                return Err(RecoveryError::Ibapi(ibapi::Error::Gap(gap)));
            }
            Some(Err(e)) => return Err(RecoveryError::Ibapi(e)),
            // `next_timeout` answers `None` both at the end marker and when the slice runs out.
            None if Instant::now() >= deadline => return Err(RecoveryError::TimedOut(timeout)),
            None if returned_early(waited.elapsed(), slice) => break,
            None => {}
        }
    }

    Ok(fills.finish(pending))
}

/// Whether a blocking wait of `timeout` that produced nothing ended before its time.
///
/// `ibapi`'s timed receives answer `None` both when the time runs out and when there is nothing
/// left to wait for: a subscription past its end marker, or a notice stream the client closed on
/// shutdown. Only the second returns before the timeout.
pub(super) fn returned_early(elapsed: Duration, timeout: Duration) -> bool {
    elapsed < timeout / 2
}

/// Everything the recovery watcher thread needs.
pub(super) struct RecoveryWatcher {
    pub(super) client: Arc<Client>,
    pub(super) notices: NoticeStream,
    pub(super) contracts: ContractRegistry,
    pub(super) order_ids: OrderIdMap,
    pub(super) pending_cancels: PendingCancels,
    pub(super) pending: ExecutionBuffer,
    pub(super) known: SharedKnownLiveOrders,
    pub(super) listings: ListingLock,
    pub(super) earlier_completions: EarlierCompletions,
    /// Stamps an ended order IB lists without a completion time, as the client's other order
    /// reports are stamped.
    pub(super) clock: OrderClock,
    /// The gateway's zone, in which an order's time that names none is read.
    pub(super) session_zone: Option<TimeZone>,
    pub(super) sink: EventSink,
    /// The runtime the order check, which is shared with the other venues, runs its timers on.
    pub(super) runtime: tokio::runtime::Handle,
    /// Which API clients' executions recovery reports.
    pub(super) scope: ExecutionScope,
}

/// What became of one attempt at recovering a gap's fills.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recovery {
    /// The gap is done with: its fills were recovered, or reported given up.
    Done,
    /// It failed and will be tried again.
    Retry,
    /// The stream has ended, or its consumer has gone.
    StreamClosed,
}

impl RecoveryWatcher {
    /// Watch for gaps, recover their fills, and check how the orders held as live ended, until
    /// the stream ends or its consumer goes.
    ///
    /// If fill recovery keeps failing, the gap is reported as
    /// [`AccountEventKind::FillRecoveryGaveUp`] and the stream stays open. If the client shuts
    /// down for good, the watcher stops: the order-update reader ends the stream then, on the
    /// `Error::Shutdown` `ibapi` sends it.
    pub(super) fn run(self) {
        let mut tracker = GapTracker::new(HostMoment::now());
        let mut unchecked = UncheckedOrders::default();

        while self.sink.is_open() {
            let connected = self.client.is_connected();
            tracker.observe_connection(connected, HostMoment::now());

            while let Some(notice) = self.notices.try_next() {
                observe_notice(&mut tracker, &notice);
            }

            if let Some(floor) = tracker.recovery_floor(connected, || self.sink.venue_clock()) {
                match self.recover(&mut tracker, floor) {
                    // Every order held as live may have ended during the gap. Checked after the
                    // fills, so an order's fills reach the stream before how it ended.
                    Recovery::Done => unchecked.open(self.known.lock().instruments()),
                    Recovery::Retry => {}
                    Recovery::StreamClosed => return,
                }
            }

            if connected && order_check_due(&unchecked) {
                self.check_orders(&mut unchecked);
            }

            // The poll interval's sleep. It ends early on a notice, or at once if `ibapi` closed
            // the notice stream, which it does only when the client shuts down for good. Nothing
            // is left to recover then, so the watcher stops. Ending the stream is left to the
            // order-update reader, which `ibapi` hands `Error::Shutdown` explicitly.
            let waited = Instant::now();
            match self.notices.next_timeout(POLL_INTERVAL) {
                Some(notice) => observe_notice(&mut tracker, &notice),
                None if returned_early(waited.elapsed(), POLL_INTERVAL) => {
                    debug!("IBKR notice stream closed; recovery stops");
                    return;
                }
                None => {}
            }
        }
    }

    /// Recover the gap from `floor` on.
    fn recover(&self, tracker: &mut GapTracker, floor: Timestamp) -> Recovery {
        // Taken before the read: IB's retention applied when it was requested.
        let requested_at = Timestamp::now();
        match recover_fills(
            &*self.client,
            RecoveredFills::new(
                floor,
                self.scope,
                &self.contracts,
                self.session_zone.clone(),
            ),
            &self.pending,
            &self.sink,
            RECOVERY_TIMEOUT,
        ) {
            Ok(trades) => {
                info!(
                    count = trades.len(),
                    since = %floor,
                    "Recovered IBKR fills after a gap in event delivery"
                );
                for trade in trades {
                    if !self.sink.send_execution(trade) {
                        return Recovery::StreamClosed;
                    }
                }
                if !report_retention_gap(&self.sink, floor, requested_at) {
                    return Recovery::StreamClosed;
                }
                tracker.recovered();
                Recovery::Done
            }
            Err(RecoveryError::StreamClosed) => Recovery::StreamClosed,
            Err(e) => {
                warn!(error = %e, since = %floor, "IBKR fill recovery failed");
                if !tracker.recovery_failed(e.is_transport_loss()) {
                    return Recovery::Retry;
                }
                error!(
                    error = %e,
                    since = %floor,
                    "Giving up IBKR fill recovery: reconcile the gap with fetch_trades"
                );
                let gave_up = UnindexedAccountEvent::new(
                    ExchangeId::Ibkr,
                    AccountEventKind::FillRecoveryGaveUp(FillRecoveryGap::new(
                        FillRecoveryScope::AllInstruments,
                        floor,
                        // A floor comes only from a gap open, so the end is there: the gap is
                        // cleared below, once reported.
                        tracker
                            .gap_end(&self.sink.venue_clock(), HostMoment::now())
                            .map_or(floor, |end| end.max(floor)),
                        MAX_RECOVERY_FAILURES,
                        e.failure(),
                    )),
                );
                if !self.sink.send(gave_up) {
                    return Recovery::StreamClosed;
                }
                tracker.recovered();
                Recovery::Done
            }
        }
    }

    /// Check how the orders held as live on each instrument due ended, as
    /// [`recover_ended_orders`] does, with one listing of the open orders, and a lookup in IB's
    /// completed orders of each held order it no longer shows.
    ///
    /// Runs on this thread: each listing and lookup is a blocking read, so the futures the check
    /// awaits are ready at once, and the check's time budget
    /// ([`ORDER_CHECK_TIMEOUT_SECS`](crate::client::order_recovery::ORDER_CHECK_TIMEOUT_SECS)),
    /// checked between them, cannot cut one short. Each read is bounded instead by the listing's
    /// stall timeout, and a check makes at most three: the open orders, the completed orders and
    /// the executions, each once. Notices that arrive meanwhile are read once it returns.
    fn check_orders(&self, unchecked: &mut UncheckedOrders) {
        let reader = EndedOrderReader::new(
            &self.client,
            &self.listings,
            &self.contracts,
            &self.order_ids,
            &self.pending_cancels,
            &self.earlier_completions,
            &self.clock,
            self.session_zone.clone(),
        );
        let list_open = |_instruments: Vec<_>| std::future::ready(self.listed_cids());
        let lookup = |key, _| {
            let found = reader.lookup(&key);
            if let Ok(OrderLookup::Ended(order)) = &found {
                release_ended(order, &self.order_ids, &self.pending_cancels);
            }
            std::future::ready(found)
        };
        self.runtime.block_on(recover_ended_orders(
            ExchangeId::Ibkr,
            &self.known,
            unchecked,
            &NoPendingFills,
            &self.sink,
            OpenListing::Batched,
            list_open,
            lookup,
        ));
    }

    /// The client order ids of this API client's open orders, as IB lists them.
    fn listed_cids(&self) -> Result<FnvHashSet<ClientOrderId>, UnindexedClientError> {
        let listing = self.listings.open_orders(&self.client)?;
        Ok(listed_cids(
            listing,
            self.client.client_id(),
            &self.order_ids,
        ))
    }
}

/// Whether an instrument's check of how its orders held as live ended is due.
fn order_check_due(unchecked: &UncheckedOrders) -> bool {
    unchecked
        .next_due(&NoPendingFills)
        .is_some_and(|due| due <= tokio::time::Instant::now())
}

fn observe_notice(tracker: &mut GapTracker, event: &NoticeEvent) {
    match event {
        // ibapi logs each one at `warn!` itself.
        NoticeEvent::DroppedFrame(frame) => debug!(%frame, "IB frame ibapi could not deliver"),
        _ => {
            if let Some(kind) = classify_event(event) {
                info!(?event, "IBKR connectivity notice");
                tracker.observe_notice(kind, HostMoment::now());
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics are the correct failure mode
mod tests {
    use super::*;
    use crate::client::dedup::new_dedup_cache;
    use crate::client::ibkr::execution::EXECUTIONS_COVER;
    use crate::order::report::OrderReport;
    use ibapi::{
        contracts::Contract,
        orders::{CommissionAndFeesReport, Execution},
    };
    use rust_decimal::Decimal;
    use rustrade_instrument::Side;
    use rustrade_instrument::zone;

    fn at(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    /// The moment this host's clock read `s`, with tokio's clock as far on from a fixed instant as
    /// `s` is from the first time these tests use, so the two clocks agree.
    fn host(s: &str) -> HostMoment {
        static BASE: std::sync::LazyLock<tokio::time::Instant> =
            std::sync::LazyLock::new(tokio::time::Instant::now);
        let time = at(s);
        let since = time - at("2026-09-29T00:00:00Z");
        HostMoment::new(time, *BASE + std::time::Duration::try_from(since).unwrap())
    }

    #[test]
    fn classify_notice_maps_connectivity_codes() {
        assert_eq!(classify_notice(1100), Some(ConnectivityNotice::Lost));
        assert_eq!(classify_notice(1101), Some(ConnectivityNotice::Restored));
        assert_eq!(classify_notice(1102), Some(ConnectivityNotice::Restored));
        // Farm-status and other unrouted notices say nothing about order-event delivery.
        for code in [2104, 2106, 2158, 1300, 0] {
            assert_eq!(classify_notice(code), None, "code {code}");
        }
    }

    #[test]
    fn classify_event_reads_a_notice_by_its_code_and_any_gap_as_a_restoration() {
        let notice = |code| {
            NoticeEvent::Notice(ibapi::notices::Notice {
                request_id: None,
                code,
                message: String::new(),
                error_time: None,
                advanced_order_reject_json: None,
            })
        };
        assert_eq!(
            classify_event(&notice(1100)),
            Some(ConnectivityNotice::Lost)
        );
        assert_eq!(
            classify_event(&notice(1101)),
            Some(ConnectivityNotice::Restored)
        );
        assert_eq!(classify_event(&notice(2104)), None);
        for gap in [
            ibapi::subscriptions::Gap::Reconnected,
            ibapi::subscriptions::Gap::Lagged { skipped: 1 },
        ] {
            assert_eq!(
                classify_event(&NoticeEvent::Gap(gap)),
                Some(ConnectivityNotice::Restored),
                "{gap}"
            );
        }
        let frame = ibapi::notices::DroppedFrame::UnknownType {
            message_id: Some(999),
        };
        assert_eq!(classify_event(&NoticeEvent::DroppedFrame(frame)), None);
    }

    #[test]
    fn early_return_means_nothing_left_to_wait_for() {
        let timeout = Duration::from_secs(1);
        assert!(returned_early(Duration::ZERO, timeout));
        assert!(returned_early(Duration::from_millis(100), timeout));
        assert!(!returned_early(timeout, timeout));
        // A timeout slightly late or slightly early by scheduling is still a timeout.
        assert!(!returned_early(Duration::from_millis(990), timeout));
        assert!(!returned_early(Duration::from_millis(1100), timeout));
    }

    #[test]
    fn replayed_execution_is_one_answering_a_request() {
        let with_request_id = |request_id| ExecutionData {
            request_id,
            ..ExecutionData::default()
        };
        assert!(!is_replayed_execution(&with_request_id(-1)));
        // An untagged frame decodes to 0; it is not an answer to any request ibapi made.
        assert!(!is_replayed_execution(&with_request_id(0)));
        assert!(is_replayed_execution(&with_request_id(1_500_000_000)));
    }

    #[test]
    fn tracker_is_quiet_without_a_gap() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_connection(true, host("2026-09-29T14:00:01Z"));
        assert_eq!(tracker.recovery_floor(true, VenueClock::new), None);
    }

    #[test]
    fn observed_drop_recovers_from_last_connected_sample() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_connection(true, host("2026-09-29T14:00:10Z"));
        tracker.observe_connection(false, host("2026-09-29T14:00:11Z"));
        tracker.observe_connection(false, host("2026-09-29T14:05:00Z"));
        // Still down: nothing is due until delivery is restored.
        assert_eq!(tracker.recovery_floor(false, VenueClock::new), None);

        tracker.observe_connection(true, host("2026-09-29T14:05:01Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:05:01Z"));

        assert_eq!(
            tracker.recovery_floor(true, VenueClock::new),
            Some(at("2026-09-29T14:00:10Z") - RECOVERY_LOOKBACK)
        );
    }

    /// The gap is placed on IB's clock once the stream has delivered an execution IB stamped, so
    /// a host clock ahead of IB's beyond the lookback still recovers the fills IB stamped during
    /// the outage.
    #[test]
    fn a_host_clock_ahead_of_ibs_recovers_from_ibs_time() {
        let mut venue = VenueClock::new();
        // An execution IB stamped 13:58:10 arrived as the host read 14:00:00: two minutes ahead.
        venue.observe(
            at("2026-09-29T13:58:10Z"),
            host("2026-09-29T14:00:00Z").instant,
        );
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_connection(true, host("2026-09-29T14:00:10Z"));
        tracker.observe_connection(false, host("2026-09-29T14:00:11Z"));
        tracker.observe_connection(true, host("2026-09-29T14:05:00Z"));

        let floor = tracker.recovery_floor(true, || venue).unwrap();

        // IB's 13:58:20, less the drift allowed for over 10 s, less the lookback.
        assert!(
            floor <= at("2026-09-29T13:58:20Z") - RECOVERY_LOOKBACK,
            "{floor}"
        );
        assert!(
            floor > at("2026-09-29T13:58:19Z") - RECOVERY_LOOKBACK,
            "{floor}"
        );
    }

    /// A host clock stepped back before the reconnect does not end a reported gap before the
    /// outage does: the gap's start counts on on tokio's clock.
    #[test]
    fn a_host_clock_stepped_back_still_ends_the_gap_past_the_outage() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        assert_eq!(
            tracker.gap_end(&VenueClock::new(), host("2026-09-29T14:00:00Z")),
            None
        );
        tracker.observe_connection(false, host("2026-09-29T14:00:01Z"));
        // Five minutes on by tokio's clock, with the host clock an hour back.
        let now = HostMoment::new(
            at("2026-09-29T13:05:00Z"),
            host("2026-09-29T14:05:00Z").instant,
        );

        assert_eq!(
            tracker.gap_end(&VenueClock::new(), now),
            Some(at("2026-09-29T14:05:00Z"))
        );
    }

    /// A connectivity notice reaches the tracker: a restoration makes recovery due, and a notice
    /// that says nothing about delivery does not.
    #[test]
    fn a_connectivity_notice_reaches_the_tracker() {
        let notice = |code| ibapi::notices::Notice {
            request_id: None,
            code,
            message: String::new(),
            error_time: None,
            advanced_order_reject_json: None,
        };
        let mut tracker = GapTracker::new(HostMoment::now());
        observe_notice(&mut tracker, &NoticeEvent::Notice(notice(2104)));
        assert_eq!(tracker.recovery_floor(true, VenueClock::new), None);

        observe_notice(
            &mut tracker,
            &NoticeEvent::Notice(notice(LINK_RESTORED_DATA_KEPT)),
        );
        assert!(tracker.recovery_floor(true, VenueClock::new).is_some());
    }

    /// The stream's clock is the one the sink samples, and starts with no sample.
    #[test]
    fn the_sinks_clock_holds_what_it_observed() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let sink = EventSink::new(
            tx,
            crate::client::dedup::new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::default(),
        );
        assert_eq!(sink.venue_clock(), VenueClock::new());

        let before = tokio::time::Instant::now();
        sink.observe_stamp(at("2026-09-29T14:00:00Z"));

        let earliest = sink.venue_clock().earliest_at(before).unwrap();
        assert!(earliest <= at("2026-09-29T14:00:00Z"), "{earliest}");
        assert!(earliest > at("2026-09-29T13:59:59Z"), "{earliest}");
    }

    #[test]
    fn observed_reconnect_makes_recovery_due_without_a_notice() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_connection(true, host("2026-09-29T14:00:10Z"));
        tracker.observe_connection(false, host("2026-09-29T14:00:11Z"));
        tracker.observe_connection(true, host("2026-09-29T14:00:40Z"));

        assert_eq!(
            tracker.recovery_floor(true, VenueClock::new),
            Some(at("2026-09-29T14:00:10Z") - RECOVERY_LOOKBACK)
        );
    }

    #[test]
    fn restoration_without_an_observed_drop_recovers_from_the_notice() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_connection(true, host("2026-09-29T14:00:10Z"));
        // Drop and reconnect both fell between two samples.
        tracker.observe_connection(true, host("2026-09-29T14:00:11Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:00:11Z"));

        assert_eq!(
            tracker.recovery_floor(true, VenueClock::new),
            Some(at("2026-09-29T14:00:11Z") - RECOVERY_LOOKBACK)
        );
    }

    #[test]
    fn link_loss_notice_opens_gap_that_restoration_closes() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_notice(ConnectivityNotice::Lost, host("2026-09-29T14:01:00Z"));
        // TWS's link to IB is down but the socket is up: nothing to recover yet.
        tracker.observe_connection(true, host("2026-09-29T14:02:00Z"));
        assert_eq!(tracker.recovery_floor(true, VenueClock::new), None);

        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:03:00Z"));
        assert_eq!(
            tracker.recovery_floor(true, VenueClock::new),
            Some(at("2026-09-29T14:01:00Z") - RECOVERY_LOOKBACK)
        );
    }

    #[test]
    fn retention_gap_starts_at_the_floor_and_ends_before_the_cover() {
        let now = at("2026-10-24T12:00:00Z");
        let held_since = now - EXECUTIONS_COVER;
        let floor = held_since - SignedDuration::from_hours(3);
        let gap = retention_gap(floor, now).unwrap();
        assert_eq!(gap.start, floor);
        assert_eq!(gap.end, held_since - SignedDuration::from_millis(1));
        assert_eq!(gap.attempts, 1);
        assert_eq!(gap.scope, FillRecoveryScope::AllInstruments);
        assert!(matches!(
            gap.reason,
            FillRecoveryFailure::VenueRetention { held_since: h } if h == held_since
        ));
    }

    #[test]
    fn retention_gap_is_absent_when_the_cover_reaches_the_floor() {
        let now = at("2026-10-24T12:00:00Z");
        let held_since = now - EXECUTIONS_COVER;
        assert!(retention_gap(held_since, now).is_none());
        assert!(retention_gap(held_since + SignedDuration::from_secs(1), now).is_none());
        assert!(retention_gap(held_since - SignedDuration::from_secs(1), now).is_some());
    }

    /// The gap ends the moment before `held_since`, and never before it starts.
    #[test]
    fn retention_gap_ends_before_held_since_and_not_before_its_start() {
        let now = at("2026-10-24T12:00:00Z");
        let held_since = now - EXECUTIONS_COVER;

        let early = held_since - SignedDuration::from_hours(3);
        let gap = retention_gap(early, now).unwrap();
        assert_eq!(gap.start, early);
        assert_eq!(gap.end, held_since - SignedDuration::from_millis(1));

        // Less than the 1 ms the end backs off by: the end stays at the start.
        let just_before = held_since - SignedDuration::from_nanos(1);
        let gap = retention_gap(just_before, now).unwrap();
        assert_eq!((gap.start, gap.end), (just_before, just_before));
    }

    #[test]
    fn retention_gap_is_sent_and_reports_a_closed_stream() {
        let now = at("2026-10-24T12:00:00Z");
        let old = now - EXECUTIONS_COVER - SignedDuration::from_hours(1);
        let (sink, mut rx) = sink();
        assert!(report_retention_gap(&sink, now, now));
        assert!(drain(&mut rx).is_empty());
        assert!(report_retention_gap(&sink, old, now));
        let events = drain(&mut rx);
        assert_eq!(events.len(), 1);
        assert!(matches!(
            events[0].kind,
            AccountEventKind::FillRecoveryGaveUp(_)
        ));
        drop(rx);
        assert!(!report_retention_gap(&sink, old, now));
        assert!(report_retention_gap(&sink, now, now));
    }

    #[test]
    fn recovery_waits_for_the_transport() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:00:05Z"));
        assert_eq!(tracker.recovery_floor(false, VenueClock::new), None);
        assert!(tracker.recovery_floor(true, VenueClock::new).is_some());
    }

    #[test]
    fn recovered_gap_is_cleared() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:00:05Z"));
        tracker.recovered();
        assert_eq!(tracker.recovery_floor(true, VenueClock::new), None);

        // A later gap starts afresh rather than from the recovered one.
        tracker.observe_connection(true, host("2026-09-29T15:00:00Z"));
        tracker.observe_connection(false, host("2026-09-29T15:00:01Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T15:00:30Z"));
        assert_eq!(
            tracker.recovery_floor(true, VenueClock::new),
            Some(at("2026-09-29T15:00:00Z") - RECOVERY_LOOKBACK)
        );
    }

    #[test]
    fn transport_loss_during_recovery_keeps_the_gap_and_is_not_counted() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_connection(false, host("2026-09-29T14:00:01Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:01:00Z"));
        let floor = tracker.recovery_floor(true, VenueClock::new);

        for _ in 0..MAX_RECOVERY_FAILURES * 2 {
            assert!(!tracker.recovery_failed(true));
        }
        // The second drop is later than the first; the gap still starts at the first.
        tracker.observe_connection(false, host("2026-09-29T14:01:01Z"));
        assert_eq!(tracker.recovery_floor(true, VenueClock::new), floor);
    }

    #[test]
    fn repeated_other_failures_abandon_recovery() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:00:05Z"));
        for _ in 1..MAX_RECOVERY_FAILURES {
            assert!(!tracker.recovery_failed(false));
        }
        assert!(tracker.recovery_failed(false));
    }

    #[test]
    fn success_resets_the_failure_count() {
        let mut tracker = GapTracker::new(host("2026-09-29T14:00:00Z"));
        tracker.observe_notice(ConnectivityNotice::Restored, host("2026-09-29T14:00:05Z"));
        for _ in 1..MAX_RECOVERY_FAILURES {
            assert!(!tracker.recovery_failed(false));
        }
        tracker.recovered();
        assert!(!tracker.recovery_failed(false));
    }

    fn trade(id: &str) -> Trade<AssetNameExchange, InstrumentNameExchange> {
        use crate::{
            order::id::{OrderId, StrategyId},
            trade::{AssetFees, TradeId},
        };
        Trade {
            id: TradeId::new(id),
            order_id: OrderId::new("cid"),
            instrument: InstrumentNameExchange::new("AAPL"),
            strategy: StrategyId::unknown(),
            time_exchange: at("2026-09-29T14:00:00Z"),
            side: Side::Buy,
            price: Decimal::from(100),
            quantity: Decimal::ONE,
            order_filled_quantity: Some(Decimal::ONE),
            fees: AssetFees::new(AssetNameExchange::from("USD"), Decimal::ONE, None),
            origin: TradeOrigin::Order,
            position_side: None,
            client_order_id: None,
            time_source: crate::trade::TimeSource::Venue,
        }
    }

    fn sink() -> (EventSink, mpsc::UnboundedReceiver<UnindexedAccountEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            EventSink::new(
                tx,
                new_dedup_cache(),
                KnownLiveOrders::shared(ExchangeId::Ibkr),
                OrderClock::default(),
            ),
            rx,
        )
    }

    /// The sink teaches the client's live orders what each event it sends says about an order,
    /// so a later gap's order check asks only about those still live; what the order check sends
    /// through it, it has already learnt.
    #[test]
    fn the_sink_teaches_the_live_orders_what_it_sends() {
        use crate::order::{
            Order, OrderKey, OrderKind, TimeInForce,
            id::{OrderId, StrategyId},
            state::{Cancelled, Open, OrderState},
        };
        use rust_decimal_macros::dec;

        let known = KnownLiveOrders::shared(ExchangeId::Ibkr);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = EventSink::new(tx, new_dedup_cache(), known.clone(), OrderClock::default());
        let snapshot = |cid: &str, state| {
            UnindexedAccountEvent::new(
                ExchangeId::Ibkr,
                AccountEventKind::OrderSnapshot(crate::Snapshot::new(OrderReport::state_only(
                    Order {
                        key: OrderKey {
                            exchange: ExchangeId::Ibkr,
                            instrument: InstrumentNameExchange::new("AAPL"),
                            strategy: StrategyId::unknown(),
                            cid: ClientOrderId::new(cid),
                        },
                        side: Side::Buy,
                        price: Some(dec!(150)),
                        quantity: dec!(10),
                        kind: OrderKind::Limit,
                        time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                        state,
                    },
                ))),
            )
        };
        let open = || {
            OrderState::active(Open::new(
                crate::order::id::VenueOrderId::Assigned(OrderId::new("7")),
                Timestamp::now(),
                Decimal::ZERO,
            ))
        };

        assert!(sink.send(snapshot("a", open())));
        assert!(known.lock().contains(&ClientOrderId::new("a")));
        assert!(sink.send(snapshot(
            "a",
            OrderState::inactive(Cancelled::new(OrderId::new("7"), Timestamp::now(), None))
        )));
        assert!(!known.lock().contains(&ClientOrderId::new("a")));

        assert!(sink.send_event(snapshot("b", open())));
        assert!(!known.lock().contains(&ClientOrderId::new("b")));
        assert_eq!(drain(&mut rx).len(), 3);
    }

    /// A gap given up is reported with why its last read failed.
    #[test]
    fn a_failed_recovery_states_why() {
        // Not `RECOVERY_TIMEOUT`: the timeout the read ran out is stated, whatever it was.
        let timed_out = RecoveryError::TimedOut(Duration::from_secs(7));
        assert_eq!(
            timed_out.failure(),
            FillRecoveryFailure::TimedOut { timeout_secs: 7 }
        );
        assert_eq!(
            timed_out.to_string(),
            "executions request did not complete within 7s"
        );
        assert!(matches!(
            RecoveryError::Ibapi(ibapi::Error::InvalidArgument("refused".into())).failure(),
            FillRecoveryFailure::Request(reason) if reason.contains("refused")
        ));
    }

    fn drain(
        rx: &mut mpsc::UnboundedReceiver<UnindexedAccountEvent>,
    ) -> Vec<UnindexedAccountEvent> {
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    #[test]
    fn sink_delivers_a_trade_once() {
        let (sink, mut rx) = sink();
        assert!(sink.send_trade(trade("e1")));
        assert!(sink.send_trade(trade("e1")));
        assert!(sink.send_trade(trade("e2")));

        let ids: Vec<_> = drain(&mut rx)
            .into_iter()
            .map(|event| match event.kind {
                AccountEventKind::Trade(trade) => trade.id,
                other => panic!("expected a trade, got {other:?}"),
            })
            .collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0].0.as_str(), "e1");
        assert_eq!(ids[1].0.as_str(), "e2");
    }

    /// What `event` delivered: a trade's id, or an amendment's original and replacement ids.
    fn delivered(event: UnindexedAccountEvent) -> String {
        match event.kind {
            AccountEventKind::Trade(trade) => trade.id.0.to_string(),
            AccountEventKind::TradeAmended(amendment) => match amendment.kind {
                TradeAmendmentKind::Corrected { replacement } => format!(
                    "{} corrected by {}",
                    amendment
                        .original
                        .expect("an IBKR correction names its original"),
                    replacement.id
                ),
                other => panic!("expected a correction, got {other:?}"),
            },
            other => panic!("expected a trade or an amendment, got {other:?}"),
        }
    }

    fn delivered_all(rx: &mut mpsc::UnboundedReceiver<UnindexedAccountEvent>) -> Vec<String> {
        drain(rx).into_iter().map(delivered).collect()
    }

    /// A correction is stamped by the client's order clock, so it is never stamped earlier than a
    /// report the client stamped before it, even with the wall clock stepped back.
    #[test]
    fn a_correction_is_stamped_by_the_order_clock() {
        let later = Timestamp::now() + SignedDuration::from_hours(1);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = EventSink::new(
            tx,
            new_dedup_cache(),
            KnownLiveOrders::shared(ExchangeId::Ibkr),
            OrderClock::stamped_at(later),
        );
        assert!(sink.send_execution(trade("x.01.01")));
        assert!(sink.send_execution(trade("x.01.02")));

        let events = drain(&mut rx);
        let AccountEventKind::TradeAmended(amendment) = &events[1].kind else {
            panic!("expected an amendment, got {events:?}");
        };
        assert_eq!(amendment.time_exchange, later);
    }

    #[test]
    fn sink_reports_a_correction_of_a_delivered_execution() {
        let (sink, mut rx) = sink();
        let mut correction = trade("x.01.02");
        correction.price = Decimal::from(101);
        assert!(sink.send_execution(trade("x.01.01")));
        assert!(sink.send_execution(correction.clone()));

        let events = drain(&mut rx);
        assert_eq!(events.len(), 2, "{events:?}");
        let AccountEventKind::TradeAmended(amendment) = &events[1].kind else {
            panic!("expected an amendment, got {:?}", events[1]);
        };
        assert_eq!(amendment.instrument, correction.instrument);
        assert_eq!(amendment.order_id, correction.order_id);
        assert_eq!(amendment.original, Some(TradeId::new("x.01.01")));
        assert_eq!(
            amendment.kind,
            TradeAmendmentKind::Corrected {
                replacement: correction
            }
        );
    }

    /// A correction of a liquidation is one too, even when IB does not repeat the flag on it; one
    /// that reports an origin of its own keeps it.
    #[test]
    fn a_correction_keeps_the_origin_it_corrects() {
        let replacement = |events: &[UnindexedAccountEvent]| {
            let AccountEventKind::TradeAmended(TradeAmendment {
                kind: TradeAmendmentKind::Corrected { replacement },
                ..
            }) = &events[1].kind
            else {
                panic!("expected a correction, got {:?}", events[1]);
            };
            replacement.origin
        };

        let (unflagged, mut rx) = sink();
        assert!(unflagged.send_execution(trade("x.01.01").with_origin(TradeOrigin::Liquidation)));
        assert!(unflagged.send_execution(trade("x.01.02")));
        assert_eq!(replacement(&drain(&mut rx)), TradeOrigin::Liquidation);

        let (flagged, mut rx) = sink();
        assert!(flagged.send_execution(trade("y.01.01")));
        assert!(flagged.send_execution(trade("y.01.02").with_origin(TradeOrigin::Liquidation)));
        assert_eq!(replacement(&drain(&mut rx)), TradeOrigin::Liquidation);
    }

    /// The original predates the stream, so the snapshot the consumer started from counts it.
    /// Sent as a trade, the correction would count it twice.
    #[test]
    fn sink_reports_a_correction_of_an_execution_it_did_not_deliver() {
        let (sink, mut rx) = sink();
        assert!(sink.send_execution(trade("x.01.02")));
        assert_eq!(delivered_all(&mut rx), ["x.01.01 corrected by x.01.02"]);
    }

    #[test]
    fn sink_names_the_latest_revision_it_delivered() {
        let (sink, mut rx) = sink();
        for id in ["x.01.01", "x.01.02", "x.01.04"] {
            assert!(sink.send_execution(trade(id)));
        }
        assert_eq!(
            delivered_all(&mut rx),
            [
                "x.01.01",
                "x.01.01 corrected by x.01.02",
                "x.01.02 corrected by x.01.04"
            ]
        );
    }

    #[test]
    fn sink_drops_a_revision_older_than_one_delivered() {
        let (sink, mut rx) = sink();
        for id in ["x.01.02", "x.01.01", "x.01.02", "y"] {
            assert!(sink.send_execution(trade(id)));
        }
        assert_eq!(
            delivered_all(&mut rx),
            ["x.01.01 corrected by x.01.02", "y"]
        );
    }

    #[test]
    fn sink_delivers_an_execution_without_a_revision_once() {
        let (sink, mut rx) = sink();
        for id in ["e1", "e1", "x.01.01", "x.01.01"] {
            assert!(sink.send_execution(trade(id)));
        }
        assert_eq!(delivered_all(&mut rx), ["e1", "x.01.01"]);
    }

    #[test]
    fn nothing_follows_stream_terminated() {
        let (sink, mut rx) = sink();
        let other = sink.clone();
        sink.terminate(StreamTerminationReason::Error("first".into()));
        other.terminate(StreamTerminationReason::Error("second".into()));
        assert!(!other.send_trade(trade("e1")));
        assert!(!sink.is_open());

        let events = drain(&mut rx);
        assert_eq!(events.len(), 1, "exactly one terminal event: {events:?}");
        assert!(matches!(
            &events[0].kind,
            AccountEventKind::StreamTerminated(StreamTerminationReason::Error(reason)) if reason == "first"
        ));
        // The sender went with the terminal event, so the consumer sees the end of the channel.
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn sink_closes_when_consumer_goes() {
        let (sink, rx) = sink();
        assert!(sink.is_open());
        drop(rx);
        assert!(!sink.is_open());
        assert!(!sink.send_trade(trade("e1")));
    }

    const CON_ID: i32 = 265598;
    const IB_ORDER_ID: i32 = 7;

    fn registered() -> ContractRegistry {
        let contracts = ContractRegistry::new();
        contracts
            .register(
                InstrumentNameExchange::new("AAPL"),
                Contract {
                    contract_id: CON_ID,
                    ..Contract::default()
                },
            )
            .unwrap();
        contracts
    }

    /// This client's executions alone, as API client 0.
    const OWN: ExecutionScope = ExecutionScope {
        api_client_id: 0,
        other_clients: false,
    };

    fn execution(exec_id: &str, order_id: i32, time: &str) -> Executions {
        Executions::ExecutionData(ExecutionData {
            request_id: 9001,
            contract: Contract {
                contract_id: CON_ID,
                ..Contract::default()
            },
            execution: Execution {
                order_id,
                execution_id: exec_id.to_string(),
                time: time.to_string(),
                shares: 1.0,
                price: 100.0,
                cumulative_quantity: 1.0,
                ..Execution::default()
            },
        })
    }

    /// `item`, an execution, as one of API client `api_client_id`'s orders.
    fn from_api_client(api_client_id: i32, item: Executions) -> Executions {
        let Executions::ExecutionData(mut data) = item else {
            unreachable!("an execution")
        };
        data.execution.client_id = api_client_id;
        Executions::ExecutionData(data)
    }

    fn commission(exec_id: &str) -> Executions {
        Executions::CommissionAndFeesReport(CommissionAndFeesReport {
            execution_id: exec_id.to_string(),
            commission_and_fees: 1.0,
            currency: "USD".to_string(),
            ..CommissionAndFeesReport::default()
        })
    }

    #[test]
    fn recovered_fills_keep_the_window_and_this_clients_orders() {
        let contracts = registered();
        let pending = ExecutionBuffer::new();
        let mut fills = RecoveredFills::new(at("2026-09-29T14:00:00Z"), OWN, &contracts, None);

        for item in [
            // Before the window: the stream delivered it, or it predates the stream.
            execution("before", IB_ORDER_ID, "20260929 13:59:59 UTC"),
            commission("before"),
            // In the window.
            execution("gap", IB_ORDER_ID, "20260929 14:00:00 UTC"),
            commission("gap"),
            // In the window, for an order of this client's that it no longer tracks, such as one
            // placed before a restart, or, this being client 0, one entered in TWS: still this
            // client's fill.
            execution("untracked", 99, "20260929 14:00:01 UTC"),
            commission("untracked"),
            // In the window, under the tracked order's id, but another API client's order: IB
            // numbers orders per client.
            from_api_client(
                905,
                execution("other-client", IB_ORDER_ID, "20260929 14:00:02 UTC"),
            ),
            commission("other-client"),
        ] {
            fills.push(item);
        }

        let trades = fills.finish(&pending);
        let ids: Vec<_> = trades.iter().map(|trade| trade.id.0.as_str()).collect();
        assert_eq!(ids, ["gap", "untracked"]);
        // The IB order id, which the order's `Open` state carries.
        assert_eq!(trades[0].order_id.0, IB_ORDER_ID.to_string());
        assert_eq!(trades[1].order_id.0, "99");
        assert!(
            trades
                .iter()
                .all(|trade| trade.origin == TradeOrigin::Order)
        );
        assert_eq!(trades[0].fees.fees, Decimal::ONE);
        assert_eq!(pending.pending_count(), 0);
    }

    /// Another client's fill is reported only when the scope asks for it, and under IB's permanent
    /// id for the order, since its client's order id could name one of this client's. A
    /// liquidation is reported whatever the scope.
    #[test]
    fn recovered_fills_report_other_clients_by_scope_and_liquidations_always() {
        let other = |exec_id: &str, perm_id: i64, liquidation: bool| {
            let Executions::ExecutionData(mut data) = from_api_client(
                905,
                execution(exec_id, IB_ORDER_ID, "20260929 14:00:00 UTC"),
            ) else {
                unreachable!("an execution")
            };
            data.execution.perm_id = perm_id;
            data.execution.is_liquidation = liquidation;
            Executions::ExecutionData(data)
        };
        let read = |scope: ExecutionScope| {
            let contracts = registered();
            let pending = ExecutionBuffer::new();
            let mut fills =
                RecoveredFills::new(at("2026-09-29T14:00:00Z"), scope, &contracts, None);
            for item in [
                other("external", 4242, false),
                commission("external"),
                other("outside-ib", 0, false),
                commission("outside-ib"),
                other("liquidated", 4343, true),
                commission("liquidated"),
            ] {
                fills.push(item);
            }
            fills
                .finish(&pending)
                .into_iter()
                .map(|trade| {
                    (
                        trade.id.0.to_string(),
                        trade.order_id.0.to_string(),
                        trade.origin,
                    )
                })
                .collect::<Vec<_>>()
        };

        assert_eq!(
            read(OWN),
            [(
                "liquidated".to_string(),
                "perm:4343".to_string(),
                TradeOrigin::Liquidation
            )]
        );
        assert_eq!(
            read(ExecutionScope {
                other_clients: true,
                ..OWN
            }),
            [
                (
                    "external".to_string(),
                    "perm:4242".to_string(),
                    TradeOrigin::External
                ),
                (
                    "outside-ib".to_string(),
                    format!("client:905:{IB_ORDER_ID}"),
                    TradeOrigin::External
                ),
                (
                    "liquidated".to_string(),
                    "perm:4343".to_string(),
                    TradeOrigin::Liquidation
                ),
            ]
        );
    }

    /// A time that does not parse cannot be placed against the window, and dropping the execution
    /// could lose a fill from the gap, so it is kept.
    #[test]
    fn recovered_execution_with_unparseable_time_is_kept() {
        let contracts = registered();
        let pending = ExecutionBuffer::new();
        let mut fills = RecoveredFills::new(at("2026-09-29T14:00:00Z"), OWN, &contracts, None);
        fills.push(execution("garbled", IB_ORDER_ID, "not a time"));
        fills.push(commission("garbled"));

        let trades = fills.finish(&pending);
        assert_eq!(trades.len(), 1, "{trades:?}");
        assert_eq!(trades[0].id.0.as_str(), "garbled");
    }

    /// TWS can answer with a correction ahead of the execution it corrects. Both fell in the gap,
    /// so the consumer has neither: the original must go first, or the sink would report the
    /// correction of an execution the consumer never saw and then drop that execution as older.
    #[test]
    fn recovered_fills_put_an_execution_ahead_of_its_corrections() {
        let contracts = registered();
        let pending = ExecutionBuffer::new();
        let mut fills = RecoveredFills::new(at("2026-09-29T14:00:00Z"), OWN, &contracts, None);
        for item in [
            execution("x.01.02", IB_ORDER_ID, "20260929 14:00:00 UTC"),
            commission("x.01.02"),
            execution("x.01.01", IB_ORDER_ID, "20260929 14:00:00 UTC"),
            commission("x.01.01"),
            execution("y.01.01", IB_ORDER_ID, "20260929 14:00:01 UTC"),
            commission("y.01.01"),
        ] {
            fills.push(item);
        }

        let (sink, mut rx) = sink();
        for trade in fills.finish(&pending) {
            assert!(sink.send_execution(trade));
        }
        assert_eq!(
            delivered_all(&mut rx),
            ["x.01.01", "y.01.01", "x.01.01 corrected by x.01.02"]
        );
    }

    #[test]
    fn recovered_execution_without_commission_moves_to_the_stream_buffer() {
        let contracts = registered();
        let pending = ExecutionBuffer::new();
        let mut fills = RecoveredFills::new(at("2026-09-29T14:00:00Z"), OWN, &contracts, None);
        fills.push(execution("late", IB_ORDER_ID, "20260929 14:00:30 UTC"));

        assert!(fills.finish(&pending).is_empty());
        assert_eq!(pending.pending_count(), 1);

        // The report arriving on the stream afterwards completes it there.
        let Executions::CommissionAndFeesReport(report) = commission("late") else {
            unreachable!()
        };
        let trade = pending.complete_with_commission(&report).unwrap();
        assert_eq!(trade.id.0.as_str(), "late");
    }

    type Reply = Result<SubscriptionItem<Executions>, ibapi::Error>;

    /// An executions request answered from a script, read as TWS answers one.
    struct Script {
        /// Why the request itself fails, if it does.
        refusal: Mutex<Option<ibapi::Error>>,
        replies: Mutex<std::collections::VecDeque<Reply>>,
        /// Whether the replies end with TWS's end marker, rather than going silent.
        ends: bool,
    }

    impl Script {
        fn new(replies: impl IntoIterator<Item = Reply>, ends: bool) -> Self {
            Self {
                refusal: Mutex::new(None),
                replies: Mutex::new(replies.into_iter().collect()),
                ends,
            }
        }

        fn refused(refusal: ibapi::Error) -> Self {
            Self {
                refusal: Mutex::new(Some(refusal)),
                ..Self::new([], true)
            }
        }
    }

    impl ExecutionSource for Script {
        fn executions(&self, _: ExecutionFilter) -> Result<impl ExecutionReplies, ibapi::Error> {
            match self.refusal.lock().take() {
                Some(refusal) => Err(refusal),
                None => Ok(self),
            }
        }
    }

    impl ExecutionReplies for &Script {
        fn next_timeout(&self, timeout: Duration) -> Option<Reply> {
            if let Some(reply) = self.replies.lock().pop_front() {
                return Some(reply);
            }
            // Past the end marker `ibapi` answers at once; a silent TWS lets the time run out.
            if !self.ends {
                std::thread::sleep(timeout);
            }
            None
        }
    }

    fn data(item: Executions) -> Reply {
        Ok(SubscriptionItem::Data(item))
    }

    fn singapore() -> Option<TimeZone> {
        Some(zone::get("Asia/Singapore").unwrap())
    }

    fn recover(
        script: &Script,
        sink: &EventSink,
        timeout: Duration,
    ) -> Result<Vec<String>, RecoveryError> {
        let contracts = registered();
        let fills = RecoveredFills::new(at("2026-09-29T14:00:00Z"), OWN, &contracts, singapore());
        let trades = recover_fills(script, fills, &ExecutionBuffer::new(), sink, timeout)?;
        Ok(trades
            .into_iter()
            .map(|trade| format!("{} at {}", trade.id.0, trade.time_exchange))
            .collect())
    }

    #[test]
    fn recovery_reads_the_replies_to_the_end_marker() {
        let (sink, _rx) = sink();
        let script = Script::new(
            [
                Ok(SubscriptionItem::Notice(ibapi::notices::Notice {
                    request_id: Some(9001),
                    code: 2176,
                    message: "a warning bound to the request".to_string(),
                    error_time: None,
                    advanced_order_reject_json: None,
                })),
                // Times that name no zone, read in the session's: one second before the floor,
                // and at it.
                data(execution("before", IB_ORDER_ID, "20260929 21:59:59")),
                data(commission("before")),
                data(execution("gap", IB_ORDER_ID, "20260929 22:00:00")),
                data(commission("gap")),
            ],
            true,
        );

        let recovered = recover(&script, &sink, RECOVERY_TIMEOUT).unwrap();
        assert_eq!(recovered, ["gap at 2026-09-29T14:00:00Z"]);
    }

    #[test]
    fn recovery_fails_when_the_request_is_refused() {
        let (sink, _rx) = sink();
        let script = Script::refused(ibapi::Error::ConnectionFailed);
        assert!(matches!(
            recover(&script, &sink, RECOVERY_TIMEOUT),
            Err(RecoveryError::Ibapi(ibapi::Error::ConnectionFailed))
        ));
    }

    #[test]
    fn recovery_fails_on_an_error_reply() {
        let (sink, _rx) = sink();
        let script = Script::new(
            [
                data(execution("gap", IB_ORDER_ID, "20260929 22:00:00")),
                Err(ibapi::Error::ConnectionReset),
                data(commission("gap")),
            ],
            true,
        );
        assert!(matches!(
            recover(&script, &sink, RECOVERY_TIMEOUT),
            Err(RecoveryError::Ibapi(ibapi::Error::ConnectionReset))
        ));
    }

    #[test]
    fn recovery_times_out_when_tws_goes_silent() {
        let (sink, _rx) = sink();
        let script = Script::new(
            [data(execution("gap", IB_ORDER_ID, "20260929 22:00:00"))],
            false,
        );
        assert!(matches!(
            recover(&script, &sink, Duration::from_millis(50)),
            Err(RecoveryError::TimedOut(timeout)) if timeout == Duration::from_millis(50)
        ));
    }

    #[test]
    fn recovery_stops_when_the_consumer_goes() {
        let (sink, rx) = sink();
        drop(rx);
        let script = Script::new(
            [data(execution("gap", IB_ORDER_ID, "20260929 22:00:00"))],
            true,
        );
        assert!(matches!(
            recover(&script, &sink, RECOVERY_TIMEOUT),
            Err(RecoveryError::StreamClosed)
        ));
    }
}
