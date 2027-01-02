use crate::{
    EngineEvent, Timed,
    engine::{
        clock::{EngineClock, HistoricalClock},
        state::position::PositionSeed,
    },
    error::RustradeError,
    execution::{
        AccountStreamEvent,
        held_groups::{HeldGroups, Hold, Release},
        request::{ExecutionRequest, cancelled_unsent, dropped_open},
    },
    shutdown::Shutdown,
};
use fnv::FnvHashMap;
use futures::{Stream, stream::FusedStream};
use jiff::{SignedDuration, Timestamp};
use market::{FoldSplit, FoldedSplits};
use rustrade_data::{event::MarketEvent, streams::consumer::MarketStreamEvent};
use rustrade_execution::{
    AccountEvent, AccountEventKind, UnindexedAccountEvent,
    corporate_action::VenueCorporateAction,
    error::OrderError,
    exchange::mock::{
        CorporateActionRefusal, CorporateActionResponse, SimulatedVenue, VenueOutcome,
    },
    indexer::AccountEventIndexer,
    market::MarketObservation,
    order::{
        Order, OrderEvent, UnindexedOrderKey,
        deadline::OrderDeadline,
        id::ClientOrderId,
        report::OrderReport,
        request::{
            CancelThenOpen, OrderRequestAmend, OrderRequestCancel, OrderRequestOpen,
            UnindexedOrderResponseAmend, UnindexedOrderResponseCancel,
        },
        state::UnindexedOrderState,
    },
};
use rustrade_instrument::{
    corporate_action::{CorporateActionKind, SplitRoundingPolicy},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use rustrade_integration::{
    channel::UnboundedRx,
    collection::{FnvIndexMap, snapshot::Snapshot},
};
use smol_str::SmolStr;
use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, VecDeque},
    pin::Pin,
    sync::{Mutex, PoisonError},
    task::{Context, Poll},
};
use tracing::info;
use venue_feed::VenueFeedLog;

/// Builds the execution half of a deterministic simulation.
pub mod builder;
mod history;
pub mod market;
/// One starting state for a simulated venue and the `Engine` trading on it.
pub mod start;
/// Drives a simulation from outside, one instant at a time.
pub mod stepper;
mod venue_feed;

pub use builder::{SimExecutionBuild, SimExecutionBuilder, SimVenueOptions};
pub use history::MarketHistory;
pub use market::VenueMarketUpdate;
pub use start::{SimStart, SimStartError, StartBalance};
pub use stepper::{SimEngine, SimStepError, SimStepper, StepAudit};
pub use venue_feed::VenueFeedError;

/// One simulated venue and everything needed to drive it deterministically.
///
/// Built by [`SimExecutionBuilder::add_venue`]; consumed by [`SimRunner::new`].
#[derive(Debug)]
pub struct SimVenue {
    /// The venue's state machine: ledger, pricing, and the order its output must be delivered in.
    pub venue: SimulatedVenue,
    /// Translates between the `Engine`'s indices and the venue's exchange-native names.
    ///
    /// Owned per venue because [`SimRunner`] replaces [`ExecutionManager`], which is where this
    /// translation and the initial account snapshot otherwise live.
    ///
    /// [`ExecutionManager`]: crate::execution::manager::ExecutionManager
    pub indexer: AccountEventIndexer,
    /// Receives the `Engine`'s [`ExecutionRequest`]s for this venue.
    ///
    /// Drained inline on the engine's own thread — never handed to a task, which is the whole
    /// difference between this path and [`ExecutionManager`]'s.
    ///
    /// [`ExecutionManager`]: crate::execution::manager::ExecutionManager
    pub request_rx: UnboundedRx<ExecutionRequest>,
    /// Simulated delay from the `Engine` issuing a request to the venue acting on it.
    ///
    /// The venue really does act at that later instant, against the market it holds then — see
    /// [`SimRunner`]'s `# A request is booked when it arrives`.
    pub to_venue: SignedDuration,
    /// Simulated delay from the venue acting to the `Engine` observing the result.
    pub from_venue: SignedDuration,
    /// The positions this venue was started with, when it was built from a [`SimStart`] by
    /// [`SimExecutionBuilder::add_venue_with_start`]: the `Engine` must be seeded with exactly
    /// these. `None` for a venue built from its configuration alone.
    ///
    /// [`SimStepper`] checks the `Engine` against them on its first call. Public like every field
    /// here, but setting it by hand changes only what that check expects, not what the venue
    /// holds: build from a [`SimStart`] instead.
    pub position_seeds: Option<Vec<PositionSeed>>,
    /// What traded before the session, which [`venue`](Self::venue) has yet to count: see
    /// [`SimVenueOptions::market_history`]. [`SimRunner::new`] and [`SimStepper::new`] have it
    /// counted, as they know when the session starts, and leave `None` here.
    pub market_history: Option<MarketHistory>,
}

/// `venues`, each having counted its [`market_history`](SimVenue::market_history), if it has one,
/// as what traded before a session that starts at `start`, or why one cannot.
pub(crate) fn with_histories_counted(
    venues: FnvIndexMap<ExchangeIndex, SimVenue>,
    start: Timestamp,
) -> Result<FnvIndexMap<ExchangeIndex, SimVenue>, String> {
    venues
        .into_iter()
        .map(|(index, mut slot)| {
            if let Some(history) = slot.market_history.take() {
                let exchange = slot.venue.exchange;
                slot.venue = history
                    .fill(slot.venue, &slot.indexer.map, start)
                    .map_err(|error| format!("simulated venue {exchange}: {error}"))?;
            }
            Ok((index, slot))
        })
        .collect()
}

/// What a venue owes, erased to one type so differently-typed responses can share one queue.
///
/// The erasure happens here rather than on [`VenueOutcome`] so that `rustrade-execution` keeps its
/// precise per-request response types and never learns that a scheduling queue exists.
#[derive(Debug)]
enum Deliverable {
    /// A balance or trade the venue produced while booking a request.
    Account(UnindexedAccountEvent),
    /// The response to an [`ExecutionRequest::Open`].
    OpenResponse(Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>),
    /// The response to an [`ExecutionRequest::Cancel`].
    CancelResponse(UnindexedOrderResponseCancel),
    /// The response to an [`ExecutionRequest::Amend`].
    AmendResponse(UnindexedOrderResponseAmend),
}

/// Something a venue has yet to do: a request the `Engine` has issued, or a deadline of its own.
///
/// A request is indexed and owned at the moment it was drained rather than when it is acted on,
/// so a misconfigured key is reported against the request that carried it — see [`SimRunner`]'s
/// `# Panics`.
#[derive(Debug)]
enum Action {
    Open(OrderRequestOpen<ExchangeId, InstrumentNameExchange>),
    Cancel(OrderRequestCancel<ExchangeId, InstrumentNameExchange>),
    Amend(OrderRequestAmend<ExchangeId, InstrumentNameExchange>),
    /// The cancels of a cancel-then-open group, whose opens wait in the venue's [`HeldGroups`]
    /// under `group` until the cancels' answers have reached the `Engine` side: see
    /// [`ExecutionRequest::CancelThenOpen`] and [`SimRunner`]'s `# A cancel-then-open group`.
    CancelThenOpen {
        cancels: Vec<OrderRequestCancel<ExchangeId, InstrumentNameExchange>>,
        group: u64,
    },
    /// Move the venue's clock to its own next deadline, an order's expiry or a holding-cost
    /// boundary. See [`SimRunner`]'s `# A venue's own deadlines`.
    Wake,
}

/// The wake-ups each venue has queued for its own next deadline.
///
/// A venue's deadline moves whenever the venue does — an order rests with an earlier expiry, a
/// position opens and has a boundary to be charged at, an order is cancelled — so it is re-read
/// after every action and every market event routed to the venue. A wake-up is queued only when
/// the deadline is earlier than the earliest one already queued. One queued for a deadline that has
/// since moved later still pops, moves the venue's clock to an instant at which it has nothing to
/// do, and queues the real one, which costs one empty step. Queuing on every change instead would
/// grow the queue by one entry per change, for as long as the furthest deadline: a strategy
/// re-placing a week-long good-till-date quote on every tick would hold one per tick for a week.
#[derive(Debug)]
pub(crate) struct Wakeups {
    /// The earliest wake-up queued for each venue and not yet popped.
    queued: FnvHashMap<ExchangeIndex, Timestamp>,
    /// The session start. A deadline before it — a seeded order that had already expired — is
    /// woken for at the session start instead, so nothing is stamped before the run began.
    floor: Timestamp,
    /// Set once the source is exhausted: simulated time then ends with the last source event, as
    /// it always has, so no deadline after it is woken for. See [`SimRunner`]'s `# Termination`.
    stopped: bool,
}

impl Wakeups {
    fn new(floor: Timestamp) -> Self {
        Self {
            queued: FnvHashMap::default(),
            floor,
            stopped: false,
        }
    }

    /// Queue a wake-up at `venue`'s next deadline, unless one at or before it is already queued.
    fn arm(
        &mut self,
        pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
        seq: &mut u64,
        exchange: ExchangeIndex,
        venue: &SimulatedVenue,
    ) {
        if self.stopped {
            return;
        }

        let Some(deadline) = venue.next_deadline() else {
            return;
        };
        let deadline = deadline.max(self.floor);

        if self
            .queued
            .get(&exchange)
            .is_some_and(|queued| *queued <= deadline)
        {
            return;
        }
        self.queued.insert(exchange, deadline);

        push(
            pending,
            seq,
            deadline,
            CLASS_ACTION,
            exchange,
            Payload::Act(Action::Wake),
        );
    }

    /// Whether a wake-up for `exchange` popped at `time` is the earliest one queued for it,
    /// consuming it if so. Any other has been overtaken by an earlier one that has already woken
    /// the venue, and must do nothing.
    fn take(&mut self, exchange: ExchangeIndex, time: Timestamp) -> bool {
        let live = self.queued.get(&exchange) == Some(&time);
        if live {
            self.queued.remove(&exchange);
        }
        live
    }

    /// Stop waking venues: the source is exhausted. Every queued wake-up becomes a no-op.
    fn stop(&mut self) {
        self.stopped = true;
        self.queued.clear();
    }
}

/// What one queue entry holds: something owed to the `Engine`, or something owed to a venue.
///
/// Both directions share one queue because both are events on one simulated timeline and their
/// relative order is the thing that has to be decided. Splitting them into two queues would make
/// "is this order booked against the market as of its arrival instant" a comparison between two
/// data structures rather than a pop from one.
#[derive(Debug)]
enum Payload {
    /// Engine-bound: emitted by [`SimRunner`] as an [`EngineEvent`].
    Deliver(Deliverable),
    /// Venue-bound: executed against [`SimVenue::venue`], and never emitted.
    Act(Action),
    /// The cancel `cid` of the held group `group` answered, `failed` or not, as the
    /// `ExecutionManager` learns it: never emitted. Due when the answer reaches the `Engine` side,
    /// ahead of the answer itself, as the manager releases a group's opens before the `Engine`
    /// reads the answer. See [`SimRunner`]'s `# A cancel-then-open group`.
    Answer {
        group: u64,
        cid: ClientOrderId,
        failed: bool,
    },
}

/// One payload and the simulated instant it comes due.
#[derive(Debug)]
struct ScheduledEvent {
    time: Timestamp,
    /// Precedence within one instant. See [`SimRunner`]'s ordering contract.
    ///
    /// Part of [`Ord`] rather than of the peek alone. Comparing it only where the queue is
    /// weighed against the source would let [`BinaryHeap::peek`] answer with a low-priority entry
    /// while a high-priority one sat behind it at the same instant — #289 reintroduced silently,
    /// and invisible to the result-stability fixture, whose strategy sends one order kind.
    class: u8,
    /// Monotone tie-break within one instant and class. Ordering on `(time, class)` alone would be
    /// unspecified: a [`BinaryHeap`] is not a stable sort, so equal keys pop in an arbitrary order.
    seq: u64,
    exchange: ExchangeIndex,
    payload: Payload,
}

impl ScheduledEvent {
    /// The key this entry is ordered by, and the one a peek is compared against.
    fn key(&self) -> (Timestamp, u8, u64) {
        (self.time, self.class, self.seq)
    }
}

impl PartialEq for ScheduledEvent {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for ScheduledEvent {}

impl PartialOrd for ScheduledEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScheduledEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

/// Default [`SimRunner::with_feedback_limit`]: account deliverables emitted with no intervening
/// source event, venue feed event or venue deadline before a run is abandoned as a feedback cycle
/// (see [`RustradeError::SimFeedbackLoop`]).
///
/// Generous enough that no realistic strategy reaches it — it allows roughly three thousand orders
/// opened simultaneously against one market event — and small enough that a runaway is reported in
/// milliseconds rather than filling memory first.
///
/// # Resting fills spend from the same budget
/// A tick that crosses many resting orders at once emits three deliverables per fill, so around
/// three thousand simultaneous fills reach this limit too. The budget is per source event —
/// `since_source` is reset when a source event is returned, *before* that event is routed to the
/// venues, when a venue feed event is, and when a venue is woken at its own deadline — so the
/// accounting is right, but a run abandoned this way is reporting a wide book rather than the
/// feedback cycle [`RustradeError::SimFeedbackLoop`] names. Raise the limit with
/// [`SimRunner::with_feedback_limit`] if that is the case.
///
/// # Booking a request does not spend from it
/// Only what the `Engine` is shown is counted. A venue acting on a request emits nothing, and
/// every action produces at least a response, so a cycle is still bounded by the deliverables it
/// generates — and the limit means the same number of emitted events it always did.
pub const DEFAULT_FEEDBACK_LIMIT: usize = 10_000;

/// Precedence of a venue-bound action within one instant. See [`SimRunner`]'s ordering contract.
///
/// Lowest, so a venue has acted on everything it was handed for instant `T` before the `Engine` is
/// shown anything stamped `T` — which is what the drain-then-peek order of an earlier design did
/// structurally, and what keeps this change from moving any existing result.
const CLASS_ACTION: u8 = 0;

/// Precedence of an auxiliary or control event within one instant.
const CLASS_AUX: u8 = 1;

/// Precedence of an account deliverable within one instant.
const CLASS_ACCOUNT: u8 = 2;

/// Precedence of an order's [`cancel_after`] deadline within one instant: after every account
/// deliverable, so a fill or acknowledgement stamped at the deadline reaches the `Engine` first,
/// and before market data, so the cancel the `Engine` sends at the deadline acts before a tick
/// stamped then can fill the order.
///
/// [`cancel_after`]: rustrade_execution::order::request::RequestOpen::cancel_after
const CLASS_DEADLINE: u8 = 3;

/// Precedence of a venue feed's event within one instant: after the deadlines, as any market data
/// is, and before the market data the `Engine` is shown, so a strategy decides on a bar with the
/// venues already at its close.
const CLASS_VENUE: u8 = 4;

/// Precedence of a market data event within one instant.
const CLASS_MARKET: u8 = 5;

/// Precedence of a source event within one instant. See [`SimRunner`]'s ordering contract.
fn source_class<MarketKind>(event: &EngineEvent<MarketKind>) -> u8 {
    match event {
        // Market data is marked to last, so a fill at the same instant is already in the position
        // it prices. This is the ordering #289 is about.
        EngineEvent::Market(_) => CLASS_MARKET,
        // An account event injected into the source ranks with the ones this runner schedules.
        EngineEvent::Account(_) => CLASS_ACCOUNT,
        // Auxiliary and control events lead, matching the merge this runner reads from: a stock
        // split reaches a venue before the market data at that instant, which is at the new scale.
        _ => CLASS_AUX,
    }
}

/// Deterministic, synchronous driver for one or more [`SimulatedVenue`]s.
///
/// A `Stream` of [`EngineEvent`]s that merges a time-ordered source (market data plus auxiliary
/// events) with the account events its own venues produce, and is intended to be polled **inline**
/// by [`async_run`](crate::engine::run::async_run) — that is, by the `Engine`'s own task, with no
/// channel or forwarding task in between.
///
/// # Why inline polling is the whole point
/// The `Engine` sends its execution requests synchronously *inside* `Engine::process`, so by the
/// time `process` returns, every request that event provoked is already queued on this runner's
/// receivers. The next poll therefore observes them and queues each one at the instant its venue
/// will act on it — all before the next source event is drawn.
///
/// Forwarding the source through a channel instead, as a live system does, hands that decision to
/// the tokio scheduler: an always-ready market source races arbitrarily far ahead of the engine and
/// account events land at a scheduler-determined index within it. Balance and position *quantities*
/// survive that, because they do not depend on where in the sequence a fill lands; every
/// time-derived statistic does not.
///
/// # A request is booked when it arrives
///
/// Observing a request and acting on it are separate instants. A request the `Engine` issued at
/// `T` is queued the moment it is observed, but stamped `T + to_venue`, and the venue does not see
/// it until the queue reaches that instant — by which time every source event up to it has been
/// routed. So an order is matched against the market its venue actually holds when it arrives.
///
/// Three things follow that are otherwise unrepresentable, and each is pinned by a test:
///
/// - **A tick that prints while a request is in flight cannot fill it.** The order is not on the
///   book yet. Booking on the poll that observed the request instead would let liquidity that was
///   gone before the order existed trade against it.
/// - **An order that is marketable when it arrives crosses as the aggressor**, paying the book,
///   rather than resting at a price the market had already left and being filled there later.
/// - **A cancel can lose to a fill.** A fill struck between a cancel being sent and arriving
///   retires the order first, and the cancel is answered
///   [`ApiError::OrderAlreadyFullyFilled`](rustrade_execution::error::ApiError::OrderAlreadyFullyFilled).
///   This is the race `to_venue` exists to model; booking on observation made the cancel win every
///   time, at any latency.
///
/// With a `to_venue` of zero the two instants coincide on every request, so none of this moves a
/// result that a zero-latency run already produced.
///
/// # A cancel-then-open group
/// An [`ExecutionRequest::CancelThenOpen`] issued at `T` reaches the venue at `T + to_venue`, where
/// its cancels act together. Their answers reach the `Engine` side at `T + to_venue + from_venue`,
/// which is where a live `ExecutionManager` waits for them. Its opens are then sent, and act at
/// `T + 2·to_venue + from_venue`: one simulated round trip after the cancels, the gap a live run
/// has too. When a cancel failed and the group drops its opens, each open's answer is delivered
/// with the cancels' answers instead, and the venue never sees it.
///
/// An open is held until its group's last cancel answer reaches the `Engine` side, released just
/// ahead of that answer, as the `ExecutionManager` releases it. A cancel the `Engine` issues for
/// it at `T'` before then is answered at `T'`, cancelled, and never reaches the venue, as the
/// manager answers it; a group carrying such a cancel waits for what the held open waited for.
/// See [`CancelThenOpen`]'s `# What is and is not guaranteed`.
///
/// # Ordering contract
/// Queue entries and source events are merged on `(time, class)`, where `class` breaks a tie within
/// one instant:
///
/// | class | entries |
/// |---|---|
/// | 0 | venue-bound actions — requests this runner has yet to book, venues' own deadlines |
/// | 1 | auxiliary and control — corporate actions, contract expiries |
/// | 2 | account — balances, trades, order responses |
/// | 3 | order deadlines — an order's `cancel_after` running out |
/// | 4 | the venue feed, if there is one: see `# A venue feed` |
/// | 5 | market data |
///
/// Actions leading is the tie-break described above: of the things stamped `T`, a venue acts on
/// what it was handed before the `Engine` is shown anything. Auxiliary events keeping the next tie
/// matches the source merge this runner reads from: a stock split must reach a venue before the
/// market data stamped at that instant, which is at the new scale. Account events preceding market
/// data at one instant is the rule this type exists for — a fill stamped at `T` must reach the
/// `Engine` before the market event at `T` marks the resulting position to that price, or the
/// terminal `pnl_unrealised` describes a position the run did not hold. An order deadline follows
/// every account event at its instant, so the `Engine` has a fill stamped at the deadline before it
/// decides what is left to cancel, and precedes market data, so the cancel it sends acts before a
/// tick at that instant could fill the order. See `# An order's cancel_after`.
///
/// # A corporate action reaches the venues too
/// A [`CorporateAction`](EngineEvent::CorporateAction) in the source is handed to every venue whose
/// own exchange lists its instrument, with [`SimulatedVenue::apply_corporate_action`], under the
/// event's rounding `policy`. On a stock split the venue cancels or adjusts the orders on the
/// instrument, by its
/// [`MockExecutionConfig::split`](rustrade_execution::client::mock::MockExecutionConfig::split)
/// rule, restates the account's holding of it, and trades nothing on it until its next market
/// event. A whole-number forward split adjusts the options on the instrument too, at the venue as
/// in the `Engine`: see the method's `# What a split does to the options on the equity`.
///
/// **The `Engine` hears of it from the venue.** It is shown the venue's
/// [`AccountEventKind::CorporateAction`] in place of the source's event, one `from_venue` leg
/// later, and applies the action from that. So a fill made before a split reaches the `Engine`
/// before the split does, and an order the venue adjusted after it, as all are on one stream:
/// - For that leg the `Engine` can be shown a price at the new scale while its position is still on
///   the old one, and its unrealised PnL is off by the split until the venue's event arrives.
/// - An order or amend the `Engine` sends in that leg, or sent before the split and still on its
///   way at it, reaches the venue after the split, on the terms it was sent with. The `Engine`
///   keeps those when it applies the split: see
///   [`Engine::process_venue_corporate_action`](crate::engine::Engine::process_venue_corporate_action).
/// - An auxiliary event at the split's own instant, such as a command given with it, reaches the
///   `Engine` before the split, even at a `from_venue` of zero. Market data at that instant comes
///   after the split then.
/// - An action no venue has, as one every venue refuses, is shown to the `Engine` from the source.
///
/// The market this runner holds for the instrument and those options is restated with
/// [`VenueMarketUpdate::apply_split`], and put back with [`VenueMarketUpdate::undo_split`] when the
/// split is undone, so the venue goes on pricing them as the `Engine` does.
///
/// A venue can refuse a split it cannot settle, such as a reverse split while the account holds an
/// option on the equity: see [`CorporateActionRefusal`]. The run then ends with
/// [`RustradeError::CorporateActionRefused`] before the `Engine` is shown the split, as the two
/// would go on with different share counts. An action the `Engine` refuses for the same reason,
/// such as a split of an option, changes nothing on either side, and the run goes on. Undoing a
/// split that can no longer be undone, as once it has traded, ends the run: correct the split and
/// run again.
///
/// **Known limitation:** an `Engine` that holds several positions in one instrument, under
/// [`OmsMode::Hedging`](crate::engine::state::position::OmsMode::Hedging), rounds each by itself at
/// a split under [`SplitRoundingPolicy::Floor`], and the venue rounds the one balance it holds. The
/// two can then hold different share counts after the split. The `Engine` can also refuse, with an
/// [`EngineOutput::UnsupportedCorporateAction`](crate::engine::EngineOutput::UnsupportedCorporateAction),
/// to undo a split the venue undoes. The run goes on in both cases.
///
/// The split acts only on what the venue holds when the runner takes it from the source. An order
/// the `Engine` sent before the split that reaches the venue after it, one `to_venue` leg later,
/// arrives as a new order on its pre-split terms and is neither cancelled nor adjusted, as at a
/// live venue that receives it after its own adjustment.
///
/// `class` is compared inside the queue's own ordering, not only where the queue is weighed against
/// the source. Comparing it at the peek alone would let the queue hand back a low-priority entry
/// while a high-priority one sat behind it at the same instant.
///
/// Within one instant and class, delivery follows booking order: every account event a request
/// produced precedes that request's response, so "the `Engine` has the response" implies "the
/// `Engine` has already seen every account event for that order".
///
/// ## Only four of the six classes are ever emitted
///
/// An action is a queue entry, not an event: it is run against its venue and produces the next
/// entries, and the `Engine` never sees it. It shares the queue because both directions are events
/// on one simulated timeline and their relative order is precisely the thing that has to be
/// decided. An event of the venue feed is never emitted either: it goes to the venues, and only
/// what they do with it reaches the `Engine`.
///
/// ## A fill caused by market data does not add a class of its own
///
/// A resting order filled by a tick looks at first like an exception to "account leads market",
/// since it must follow the very event that caused it. It is not, and the four claims below are
/// the whole of why.
///
/// 1. **`class` is within-instant precedence between a deliverable and the *source*, not a record
///    of what caused what.** It answers "of the things stamped `T`, which does the `Engine` see
///    first", and nothing else. Causality is not expressible in it and does not need to be.
/// 2. **Every scheduled deliverable ranks as an account event, whatever produced it.** A fill
///    provoked by a request and a fill provoked by a tick are both account events to the `Engine`
///    and are marked identically.
/// 3. **Causality is structural, not a matter of priority.** Market state is applied and matched
///    when an event is **emitted**, never when it is peeked. So anything a tick enqueues is
///    enqueued during the poll that returns that tick, and is therefore drawn from the queue only
///    on a later poll — after the tick, at any latency, without any rule saying so.
/// 4. **At `from_venue = 0` it is delivered immediately after its tick and before the remaining
///    source events at that instant**, because the fill and those events share an instant and the
///    account class beats the market one. So the position the fill opens is still marked to `T`,
///    which is the property the contract is really about.
///
/// Claims 3 and 4 together are the contract for a tick-caused fill: booked at `T`, marked at `T`,
/// and never delivered before its own cause.
///
/// ## A bar that fills a held market order
///
/// The one exception to claim 3. Under
/// [`MarketOrderTiming::NextBar`](rustrade_execution::fill::MarketOrderTiming::NextBar) a venue
/// holds a market order for its instrument's next bar and fills it at that bar's price. A bar is
/// stamped at its close, but the order traded during it, at its open where it was there for that
/// (see [`NextBarPrice::Open`](rustrade_execution::fill::NextBarPrice::Open)), so the fill
/// happened **before** the event that reports it. This runner therefore holds back a bar that releases a held order until
/// everything due no later than it has been shown, and only then shows the bar:
///
/// - At `from_venue = 0` the fill is due at the bar's own instant, and as an account event it
///   precedes the bar. The `Engine` sees the bar with its order already filled, and marks the
///   position the fill opened to that bar's close, as claim 4 promises a tick-caused fill.
/// - Every other account event that bar produced goes with it, resting fills included, since a
///   venue's balances are restatements that must arrive in the order the venue booked them.
/// - With a delay back from the venue, the fill is due after the bar and is shown after it, as any
///   delayed fill is.
/// - An order the `Engine` sends in reply to such a fill, before it is shown the bar, still reaches
///   a venue whose market is already that bar's. The bar is stamped at its close, so the venue has
///   no earlier market of that bar to book it against. A market order is held for the bar after;
///   a limit order is judged against the close.
///
/// A bar that releases nothing, and every event that is not a bar, is shown at once, as always.
///
/// An order a venue holds on a stale market under
/// [`StaleMarketPolicy::Wait`](rustrade_execution::fill::StaleMarketPolicy::Wait) is no exception
/// either. The next fresh observation releases it, but fills it at the market that observation
/// leaves, so the fill follows the observation as a resting fill does.
///
/// # A venue feed
/// [`with_venue_feed`](Self::with_venue_feed) gives the venues market data the `Engine` is never
/// shown, so a strategy can decide on coarse bars while its orders are matched against finer data:
/// hourly bars for the strategy, say, and one-second bars or trades for the venues. An event of it
/// is handed to the venues exactly as a source event is, at its own instant, between the source's
/// events, and drives everything a source event drives there: fills, held market orders, margin
/// checks, option expiry.
///
/// - **At one instant the venue feed goes first,** then the source's market data. A strategy
///   deciding on a bar's close trades against a venue already at that instant.
/// - **The venues still see the source's market data.** A bar that repeats trading a venue already
///   matched is left out for resting orders, as for any two feeds of one instrument. Where the
///   venue feed has nothing over a whole bar, the bar is matched itself, and a warning says so,
///   as one does where the venue feed begins on an instrument only after the source. A gap shorter
///   than the bar is not filled in: nothing is matched there, and a warning says so if the bar
///   reached prices the venue feed never showed. The warnings compare the bar with the trading
///   since the bar before it, for up to eight timeframes of an instrument.
/// - **Volume counts once too,** for a venue that charges takers for their share of it
///   ([`MarketImpactConfig`](rustrade_execution::impact::MarketImpactConfig)): the venue feed's,
///   and the source's only where the venue feed has nothing. Bars of one timeframe in both must be
///   stamped alike, as they are told apart only by when they end.
/// - **A source bar left out does not make a stale market fresh.** Under
///   [`StaleMarketPolicy::Wait`](rustrade_execution::fill::StaleMarketPolicy::Wait) the market is
///   then as old as what the venue feed last showed of it, so an order sent on the close of an
///   hourly bar waits if that was longer than `max_age` ago. A source bar that is matched itself,
///   as beside a venue feed of quotes, is fresh at its close.
/// - **Only bars are recognised as repeats.** A trade in both feeds is matched twice, so leave
///   trades out of the source on an instrument whose venue feed holds the same trading.
/// - **A source bar on an instrument the feed covers must have a period.** Without one, a venue
///   cannot tell what it repeats, and could fill an order from a price that traded before it
///   arrived. Such a bar abandons the run with [`VenueFeedError::BarWithoutPeriod`].
/// - **The session is the source's.** An event before the session start is left out, and none is
///   drawn after the source's last event, so adding a feed moves neither end of the run. Give a
///   venue what traded before the start as a [`MarketHistory`].
/// - **Quotes are not trading.** Nor is a trade on an instrument with a book, from either feed,
///   unless the venue models the queue
///   ([`QueueModel::Displayed`](rustrade_execution::fill::QueueModel::Displayed)). Where the venue
///   feed shows no trading, a venue matches an order against its quotes and also against the
///   source's bars.
/// - **Trades alone do not release a market order held for a next bar** (see
///   [`MarketOrderTiming::NextBar`](rustrade_execution::fill::MarketOrderTiming::NextBar)): it
///   waits for a bar of either feed. The first bar at an instant releases it, which is the venue
///   feed's where it has one.
/// - **The `Engine` marks positions from the source alone,** and a fill between two source events
///   at the fill's price.
/// - A corporate action in the source acts on the venues before a feed event at its instant. Give a
///   feed whose prices are adjusted, or not, as the source's are.
///
/// # A venue's own deadlines
/// A venue has things to do at instants nobody requested: an order reaching its
/// [`TimeInForce::GoodTillDate`](rustrade_execution::order::TimeInForce::GoodTillDate) deadline,
/// a held position reaching a holding-cost boundary, and a loan reaching an interest boundary
/// (see [`SimVenueOptions`]). This runner
/// reads each venue's [`SimulatedVenue::next_deadline`] after anything that can move it — an
/// action, or a market event routed to the venue — and queues one venue-bound action at that
/// instant, which moves the venue's clock there. So an expiry or a charge happens at its own
/// instant, between source events if that is where it falls, and nothing requested it, so it is
/// delivered one `from_venue` leg later, as a tick-caused fill is.
///
/// - A deadline at a source event's instant is reached before that event, as every venue-bound
///   action at an instant is.
/// - A wake-up the venue no longer needs, because its order was cancelled or filled or its
///   position closed, stays in the queue. When it pops it moves the venue's clock to an instant
///   with nothing due, which changes nothing, and the venue's real next deadline is queued.
/// - Simulated time still ends with the source. Once the source is exhausted no venue is woken,
///   so a deadline after the last source event is never reached.
/// - A deadline before the session start, such as that of a seeded order already past it, is
///   reached at the session start, so nothing is stamped before the run began.
///
/// # An order's `cancel_after`
/// An open sent with a
/// [`cancel_after`](rustrade_execution::order::request::RequestOpen::cancel_after) is timed as the
/// `ExecutionManager` times it live: from when the open is sent, so its deadline falls
/// `cancel_after` after the open left, on simulated time. When it falls due this runner emits an
/// [`AccountEventKind::OrderDeadline`], and the `Engine` cancels what is left of the order.
///
/// - An open the venue refused, filled or cancelled at once has no deadline, as live.
/// - A `cancel_after` shorter than `to_venue` falls due before the open arrives. It is emitted
///   when the open arrives instead; the `Engine` holds the order for its acknowledgement either
///   way, so the cancel goes at the same instant.
/// - An open held behind the cancels of a cancel-then-open group is timed from when it is sent,
///   once their answers are back.
/// - A deadline counts as an emitted deliverable towards the feedback budget, so a strategy that
///   reopens on every zero-delay cancel is reported as a cycle.
/// - Simulated time ends with the source, as for a venue's own deadlines: no order deadline after
///   the last source event is emitted.
///
/// # Latency is simulated, never slept
/// A request issued at `T` reaches its venue at `T + to_venue` and its result becomes visible at
/// `T + to_venue + from_venue`. Both are simulated offsets applied to the queue key, so a run's
/// wall-clock duration does not scale with the latency being modelled, and delivery order is a
/// function of the dataset alone.
///
/// `to_venue` is price-relevant, not merely a delivery delay: it is the interval during which the
/// market may move away from an order that has not arrived — see `# A request is booked when it
/// arrives`.
///
/// A fill nothing requested — a resting order crossed by a tick — pays `from_venue` alone. There
/// was no request to carry to the venue, so there is no such leg to charge, and the fill becomes
/// visible at `time_exchange + from_venue`.
///
/// # Termination
/// Exhausting the source yields [`Shutdown::AfterDrain`] once, and only then is the queue drained
/// and the stream ended. The `Engine` answers that event by suppressing further algo orders, so the
/// drain cannot be extended indefinitely by a strategy that trades on the very fills being drained
/// — and it is the `Engine` that stops generating rather than this runner silently discarding, so
/// no request is ever accepted and then dropped.
///
/// A fill booked against the final source event is still always delivered, so ending a run cannot
/// cut the ledgers short. A market order a venue still holds for a next bar, or a fresh
/// observation, that never came is retired as expired once everything else is delivered, and that
/// is delivered too, so an order this runner accepted always has an end. The
/// [`ExecutionRequest::Drain`] the `Engine` sends in reply is therefore a no-op here: this runner,
/// not the execution side, owns the moment a simulated run ends.
/// [`ExecutionRequest::Shutdown`] abandons whatever is still scheduled, matching its documented
/// meaning — including any request that has not yet reached its venue, which is therefore never
/// booked at all rather than booked and then left unreported.
///
/// ## A position opened during the drain is never marked
///
/// `Shutdown::AfterDrain` is emitted *before* the queue is emptied, so everything drained after it
/// is delivered with no market event left to follow. A position opened by any of it is therefore
/// booked but never marked, and `pnl_unrealised` — which is event-driven — keeps its post-trade
/// value.
///
/// This is a property of **termination**, not of resting orders: it applies identically to a market
/// order sent in reply to the last source event, and
/// `source_exhaustion_asks_the_engine_to_stop_before_the_queue_is_drained` has asserted it for one
/// since before limit orders existed. Fixing it would mean marking to the last known price when the
/// summary is generated, which belongs to the statistics layer. It cannot be fixed here: the only
/// thing this runner could do is emit a market event of its own, and that would be a fabricated
/// observation in a stream whose whole contract is that every market event came from the source.
///
/// # Feedback cycles are reported, not spun on
/// A strategy that opens an order in response to its own fill, against a venue whose simulated
/// round trip is zero, schedules that fill at the instant of the request that provoked it. The
/// account event then outranks every later source event forever: simulated time never advances and
/// the source is never drawn again. At most [`with_feedback_limit`](Self::with_feedback_limit)
/// account deliverables are therefore emitted with no intervening source event, venue feed event or
/// venue deadline, after which the run is abandoned with [`RustradeError::SimFeedbackLoop`],
/// readable via [`error`](Self::error). The same budget also stops a cycle whose simulated time
/// does advance, once that many deliverables fall before the next of those: a strategy answering
/// each fill with several orders, or trading on its own fills through a long gap in the data.
///
/// # Panics
/// Panics if a venue reports an account event or response whose exchange, asset or instrument is
/// absent from that venue's own index, and if a simulated timestamp overflows [`Timestamp`].
/// Both mean the simulation is misconfigured in a way that would otherwise silently drop a fill,
/// which is the failure mode this type exists to remove.
#[pin_project::pin_project]
pub struct SimRunner<Source, MarketKind>
where
    Source: Stream,
    MarketKind: VenueMarketUpdate,
{
    #[pin]
    source: futures::stream::Peekable<Source>,
    /// Market data for the venues alone. See [`with_venue_feed`](Self::with_venue_feed).
    venue_feed: Option<VenueFeed<MarketKind>>,
    /// The venues and their queue, shared in shape with [`SimStepper`], which drives the same core
    /// from a caller's loop instead of from a source.
    core: SimCore<MarketKind>,
    /// Why the run was abandoned, if it was. Read through [`SimRunner::error`].
    error: Option<RustradeError>,
    source_done: bool,
    /// Latch: [`Shutdown::AfterDrain`] is emitted exactly once, when the source is exhausted.
    drain_signalled: bool,
    terminated: bool,
}

/// A venue feed as [`SimRunner`] holds it.
///
/// Never locked: a feed need only be [`Send`], and the [`Mutex`], reached through the runner's own
/// `&mut`, is what leaves the runner [`Sync`] whatever its feed is.
struct VenueFeed<MarketKind>(Mutex<PeekableFeed<MarketKind>>);

impl<MarketKind> VenueFeed<MarketKind> {
    fn get_mut(&mut self) -> &mut PeekableFeed<MarketKind> {
        self.0.get_mut().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A venue feed, one event ahead. Boxed, so that a runner without one has no type to name for it.
type PeekableFeed<MarketKind> = futures::stream::Peekable<
    Pin<
        Box<
            dyn Stream<Item = Result<MarketStreamEvent<InstrumentIndex, MarketKind>, RustradeError>>
                + Send,
        >,
    >,
>;

/// Manual because [`futures::stream::Peekable`] is [`Debug`] only when its `Source` is, and
/// demanding that of every caller would buy nothing: the field carries no state worth printing.
impl<Source, MarketKind> std::fmt::Debug for SimRunner<Source, MarketKind>
where
    Source: Stream,
    MarketKind: VenueMarketUpdate,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimRunner")
            .field("source", &"Peekable<Source>")
            .field("venue_feed", &self.venue_feed.is_some())
            .field("core", &self.core)
            .field("error", &self.error)
            .field("source_done", &self.source_done)
            .field("drain_signalled", &self.drain_signalled)
            .field("terminated", &self.terminated)
            .finish()
    }
}

impl<Source, MarketKind> SimRunner<Source, MarketKind>
where
    Source: Stream,
    MarketKind: VenueMarketUpdate,
{
    /// Construct a `SimRunner` over the provided venues and time-ordered source.
    ///
    /// `clock` must be the same [`HistoricalClock`] the `Engine` was built with: it is read to
    /// learn the simulated instant each request was issued at.
    ///
    /// `source` must be ascending by [`Timed::time`]. The backtest harness's market/auxiliary merge
    /// produces exactly that, and enforces it against a streamed market source.
    ///
    /// Each venue's account snapshot is queued immediately, ahead of any source event. Besides
    /// seeding balances and instruments it is what marks that venue's account connection healthy,
    /// which the `Engine` would otherwise wait on forever.
    ///
    /// # Opening balances are stamped at the session start
    ///
    /// The seeded balances are re-stamped to `clock`'s instant, discarding the `time_exchange` each
    /// carried in the venue's configured initial state.
    ///
    /// A seeding snapshot is not an observation on the simulated timeline — it is the account's
    /// opening condition, and the session opens at `clock`'s instant by definition. The configured
    /// stamp describes when those balances were captured in the real world, which a simulation has
    /// no use for: the clock is seeded from the market and auxiliary sources, so a balance stamped
    /// before the first market event arrives behind a clock already wound forward to it, and one
    /// stamped after it would wind the clock past the session start before any market event had
    /// been seen.
    ///
    /// Leaving it alone was not a workable alternative. `time_engine_start` is derived from the
    /// dataset at run time, so a static configuration cannot be written to agree with it, and the
    /// mismatch surfaced as `HistoricalClock received out-of-order events` logged at ERROR — once
    /// per venue, per run — for a configuration that was never wrong.
    ///
    /// Orders carried in a configured initial state keep their own stamps; they contribute to
    /// [`AccountSnapshot::time_most_recent`](rustrade_execution::AccountSnapshot::time_most_recent)
    /// alongside the balances, so a seeded order stamped ahead of the session start still advances
    /// the clock.
    ///
    /// The stamp is load-bearing for more than the clock: the seeded balance is the first point in
    /// each asset's equity series, and a drawdown window opens at the instant of its running peak.
    /// So a seeding stamp is where every reported drawdown is measured *from*, and stamping it
    /// anywhere but the session start inflates
    /// [`Drawdown::duration`](crate::statistic::metric::drawdown::Drawdown::duration) by the gap.
    ///
    /// # Panics
    /// Panics if a venue's initial snapshot references an asset or instrument absent from that
    /// venue's own index — see the type-level `# Panics` — and if a venue's [`MarketHistory`] has
    /// a bar that ended after `clock`'s instant, or a trade at it or later.
    pub fn new(
        venues: FnvIndexMap<ExchangeIndex, SimVenue>,
        source: Source,
        clock: HistoricalClock,
    ) -> Self {
        Self {
            source: futures::StreamExt::peekable(source),
            venue_feed: None,
            core: SimCore::new(venues, clock, DEFAULT_FEEDBACK_LIMIT)
                .unwrap_or_else(panic_on_fault),
            error: None,
            source_done: false,
            drain_signalled: false,
            terminated: false,
        }
    }

    /// Set how many account deliverables may be emitted with no intervening source event, venue
    /// feed event or venue deadline before the run is abandoned as a feedback cycle. Defaults to
    /// [`DEFAULT_FEEDBACK_LIMIT`].
    ///
    /// A cycle paced by a venue's own deadlines is not reported, because each wake-up starts the
    /// budget afresh: a strategy that re-places a
    /// [`GoodTillDate`](rustrade_execution::order::TimeInForce::GoodTillDate) order each time the
    /// venue expires one advances through those expiries until the next source event, or until the
    /// source is exhausted. An order's `cancel_after` deadline is different: it is emitted to the
    /// `Engine` as an account event and counted (see `# An order's cancel_after`). A cycle driven
    /// by fills is counted whatever the latency, so one that runs ahead of the source is reported
    /// even though its simulated time advances.
    ///
    /// Raise it for a strategy that legitimately opens more than a few thousand orders against a
    /// single market event, or for a book deep enough that one tick fills that many resting orders
    /// — see [`DEFAULT_FEEDBACK_LIMIT`]. Raising it will not rescue a true zero-delay cycle — that
    /// has no limit at which it terminates — so a run hitting even a large limit is otherwise
    /// reporting the configuration described in [`RustradeError::SimFeedbackLoop`].
    pub fn with_feedback_limit(mut self, limit: usize) -> Self {
        self.core.feedback_limit = limit;
        self
    }

    /// Give the venues market data of their own, which the `Engine` is never shown. Call it before
    /// the runner is first polled. See `# A venue feed` in the type's documentation.
    ///
    /// `feed` must be ascending by
    /// [`time_exchange`](rustrade_data::event::MarketEvent::time_exchange), which is checked from
    /// the session start on. It is read lazily, one event ahead. What comes before the session is
    /// read all the same, to be left out, so a long feed is best started near it. A
    /// [`Reconnecting`](MarketStreamEvent::Reconnecting) in it is ignored: a gap in the feed leaves
    /// the venues with the source's data, rather than marking their market stale.
    ///
    /// The run is abandoned, with the reason in [`error`](Self::error), when:
    /// - the feed yields an error, or, in the session, an event stamped before the one ahead of it
    ///   ([`VenueFeedError::NotAscending`]);
    /// - the source has a bar with no period on an instrument the feed covers
    ///   ([`VenueFeedError::BarWithoutPeriod`]);
    /// - the source ends and no event of the feed has reached a venue
    ///   ([`VenueFeedError::ReachedNoVenue`]).
    #[must_use]
    pub fn with_venue_feed<Feed>(mut self, feed: Feed) -> Self
    where
        Feed: Stream<Item = Result<MarketStreamEvent<InstrumentIndex, MarketKind>, RustradeError>>
            + Send
            + 'static,
    {
        self.core.venue_feed.supply();
        self.venue_feed = Some(VenueFeed(Mutex::new(futures::StreamExt::peekable(
            Box::pin(feed),
        ))));
        self
    }

    /// Why the run was abandoned, if it was.
    ///
    /// # Caller obligation
    /// A `Stream` cannot yield an error and keep its item type, so an abandoned run is reported by
    /// ending the stream — indistinguishable, to the `Engine`, from one that finished. **A caller
    /// must check this once the stream has ended**, before treating the terminal state as a
    /// result: the statistics of an abandoned run describe only the portion of the dataset that was
    /// read. [`backtest`](crate::backtest::backtest) does so.
    pub fn error(&self) -> Option<&RustradeError> {
        self.error.as_ref()
    }

    /// The venues this runner drove, for inspection once a run has ended.
    pub fn venues(&self) -> &FnvIndexMap<ExchangeIndex, SimVenue> {
        &self.core.venues
    }
}

impl<Source, MarketKind> Stream for SimRunner<Source, MarketKind>
where
    Source: Stream<Item = Timed<EngineEvent<MarketKind>>>,
    MarketKind: VenueMarketUpdate,
{
    type Item = EngineEvent<MarketKind>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let core = this.core;

        if *this.terminated {
            return Poll::Ready(None);
        }

        // Venues are seeded before any source event, so the Engine starts from a known account.
        if let Some(event) = core.seeding.pop_front() {
            return Poll::Ready(Some(event));
        }

        loop {
            // Everything the Engine emitted while processing the previous event is already queued
            // (its requests are sent synchronously inside `process`), so this observes it in full.
            if core.drain_requests().unwrap_or_else(panic_on_fault) == RequestDrain::Abandon {
                core.abandon();
                *this.terminated = true;
                return Poll::Ready(None);
            }

            // A bar held back behind the fill it released, once that fill is out: it came before
            // anything the source has yet to give.
            if let Some(event) = core.take_deferred() {
                return Poll::Ready(Some(event));
            }

            // Whether the queue's earliest entry comes due at or before the source's next event.
            // No longer only a question about account events: an entry may be a request its venue
            // has yet to act on, which has to be weighed against the source for the same reason —
            // it is due at an instant, and the market as of that instant is what it acts against.
            let mut feed_leads = None;
            let queue_leads = if core.has_deferred() {
                // Not yet due, so what is due before it is in the queue.
                true
            } else if *this.source_done {
                // Ask the Engine to stop generating *before* draining what it is already owed.
                // Doing so is what bounds the drain: the Engine suppresses further algo orders on
                // this event, so nothing new is booked while the queue empties. Suppressing at the
                // Engine rather than discarding requests here keeps the guarantee that a request
                // this runner accepted is always answered.
                if !*this.drain_signalled {
                    if let Some(error) = core.venue_feed.unused() {
                        return abandon_run(core, this.error, this.terminated, error.into());
                    }
                    *this.drain_signalled = true;
                    // The drain is a fresh stretch with no source events left to reset the budget,
                    // so it gets its own. Exceeding it means the Engine is still generating, which
                    // `AfterDrain` was just sent to stop.
                    core.since_source = 0;
                    return Poll::Ready(Some(EngineEvent::Shutdown(Shutdown::AfterDrain)));
                }

                true
            } else {
                // Copy the ordering key out so the peek's borrow of `source` ends here, freeing it
                // to be re-polled below.
                let ordering = match this.source.as_mut().poll_peek(cx) {
                    // Ordering cannot be decided until the source's next event — or its end — is
                    // known.
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => {
                        *this.source_done = true;
                        core.wakeups.stop();
                        continue;
                    }
                    Poll::Ready(Some(timed)) => (timed.time, source_class(&timed.value)),
                };

                // The venue feed is weighed against the source only once the source has a next
                // event, so nothing is drawn from it after the source ends.
                if let Some(feed) = this.venue_feed.as_mut() {
                    match poll_venue_feed(feed.get_mut(), core, cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(time)) => {
                            feed_leads = time
                                .map(|time| (time, CLASS_VENUE))
                                .filter(|feed_ordering| *feed_ordering < ordering);
                        }
                        Poll::Ready(Err(error)) => {
                            return abandon_run(core, this.error, this.terminated, error);
                        }
                    }
                }

                core.leads(feed_leads.unwrap_or(ordering))
            };

            if queue_leads {
                // Checked before popping, so the diagnostic can name the event that would have been
                // emitted rather than one already gone.
                if let Some(error) = core.check_feedback() {
                    return abandon_run(core, this.error, this.terminated, error);
                }

                match core.pop().unwrap_or_else(panic_on_fault) {
                    Step::Emitted(event) => return Poll::Ready(Some(event)),
                    // A venue acted, or was woken at its own deadline. Nothing to emit, and what it
                    // produced is now queued, so the next iteration weighs that against the source
                    // exactly as it did this one.
                    Step::Acted | Step::Woken => continue,
                    // Nothing left owed and no source to draw from: the run is over, once every
                    // market order still held for a bar that will never come is answered.
                    Step::Empty => {
                        if core.expire_held().unwrap_or_else(panic_on_fault) {
                            continue;
                        }
                        *this.terminated = true;
                        return Poll::Ready(None);
                    }
                }
            }

            if feed_leads.is_some()
                && let Some(feed) = this.venue_feed.as_mut()
            {
                // The peeked item is buffered, so this returns it synchronously, and
                // `poll_venue_feed` left nothing but a market event at the front.
                if let Poll::Ready(Some(Ok(MarketStreamEvent::Item(event)))) =
                    Pin::new(feed.get_mut()).poll_next(cx)
                {
                    if let Err(error) = core.venue_feed.advance(event.time_exchange) {
                        return abandon_run(core, this.error, this.terminated, error.into());
                    }
                    core.route_venue_event(&event)
                        .unwrap_or_else(panic_on_fault);
                }
                continue;
            }

            // The peeked item is buffered, so this returns it synchronously.
            return match this.source.as_mut().poll_next(cx) {
                Poll::Ready(Some(timed)) => {
                    if let Err(error) = core.judge_against_venue_feed(&timed.value) {
                        return abandon_run(core, this.error, this.terminated, error.into());
                    }

                    // Routed BEFORE the event is returned, which is the whole ordering rule: an
                    // order the `Engine` sends in reaction to the tick at `T` must be matched
                    // against the market as of `T`, not `T-1`. Returning first and routing on the
                    // next poll would reverse that at zero latency.
                    match core.route_source(timed.time, timed.value) {
                        Ok(Some(event)) => Poll::Ready(Some(event)),
                        // Held back behind the fill it released, which the next iteration
                        // delivers first.
                        Ok(None) => continue,
                        Err(RouteFault::Misconfigured(fault)) => panic_on_fault(fault),
                        Err(RouteFault::Diverged(error)) => {
                            return abandon_run(core, this.error, this.terminated, error);
                        }
                    }
                }
                Poll::Ready(None) => {
                    *this.source_done = true;
                    core.wakeups.stop();
                    continue;
                }
                Poll::Pending => Poll::Pending,
            };
        }
    }
}

/// Ends a run that cannot go on: records why, for [`SimRunner::error`], and ends the stream.
fn abandon_run<MarketKind>(
    core: &mut SimCore<MarketKind>,
    reason: &mut Option<RustradeError>,
    terminated: &mut bool,
    error: RustradeError,
) -> Poll<Option<EngineEvent<MarketKind>>>
where
    MarketKind: VenueMarketUpdate,
{
    *reason = Some(error);
    core.abandon();
    *terminated = true;
    Poll::Ready(None)
}

/// A runner can be shared between threads if its source can, whatever its venue feed is.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}

    assert_send_sync::<
        SimRunner<
            futures::stream::Empty<Timed<EngineEvent<rustrade_data::event::DataKind>>>,
            rustrade_data::event::DataKind,
        >,
    >();
};

/// The instant of `feed`'s next event to give the venues, or `None` once it has ended, dropping
/// what comes before it that is not one: a reconnect, or an event before the session start.
fn poll_venue_feed<MarketKind>(
    feed: &mut PeekableFeed<MarketKind>,
    core: &mut SimCore<MarketKind>,
    cx: &mut Context<'_>,
) -> Poll<Result<Option<Timestamp>, RustradeError>>
where
    MarketKind: VenueMarketUpdate,
{
    loop {
        match Pin::new(&mut *feed).poll_peek(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(None) => return Poll::Ready(Ok(None)),
            Poll::Ready(Some(Ok(MarketStreamEvent::Item(event)))) => {
                let time = event.time_exchange;
                if !core.venue_feed.skips(time, core.session_start) {
                    return Poll::Ready(Ok(Some(time)));
                }
            }
            Poll::Ready(Some(Ok(MarketStreamEvent::Reconnecting(_)))) => {}
            Poll::Ready(Some(Err(error))) => return Poll::Ready(Err(error.clone())),
        }

        // Drops the peeked item, which is buffered.
        let _ = Pin::new(&mut *feed).poll_next(cx);
    }
}

/// A simulation misconfigured in a way that would otherwise silently drop or misplace an event:
/// a key absent from a venue's own index, or a simulated instant [`Timestamp`] cannot hold.
///
/// [`SimRunner`] panics with it, as its `# Panics` says. [`SimStepper`] returns it as
/// [`SimStepError::Misconfigured`].
///
/// Its message names no driver: each reporter prefixes its own name, so the message reads as a
/// sentence whose subject is the driver that met it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SimFault(String);

impl std::fmt::Display for SimFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a source event could not be routed to the venues, and so ends the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RouteFault {
    /// The simulation is misconfigured: see [`SimFault`].
    Misconfigured(SimFault),
    /// The venues and the `Engine` would go on from different states. Reported as an error, not a
    /// panic, by both drivers: it depends on what the run holds, not on how it was set up.
    Diverged(RustradeError),
}

impl From<SimFault> for RouteFault {
    fn from(fault: SimFault) -> Self {
        Self::Misconfigured(fault)
    }
}

/// When a source event just routed to the venues is shown to the `Engine`. See [`route_market`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Routed {
    /// At once, as every event always was.
    Now,
    /// After everything due at or before it in the queue: a bar that released a held market
    /// order, whose fill is due no later than the bar at `from_venue = 0`.
    AfterReleased,
    /// Never: a corporate action a venue has, which the `Engine` learns of from the venue's own
    /// account stream.
    FromVenue,
}

/// How [`SimRunner`] reports a [`SimFault`]: a panic carrying its message, as it always has.
#[cold]
fn panic_on_fault<T>(reason: SimFault) -> T {
    panic!("SimRunner {reason}")
}

/// The venues, the queue and the bookkeeping [`SimRunner`] and [`SimStepper`] share.
///
/// What differs between the two is only where the next source event comes from, and how the end of
/// the available input is known: [`SimRunner`] peeks a `Stream`, while [`SimStepper`] is handed one
/// instant's events and told that nothing more is due at it. Everything that decides what a venue
/// does and in what order the `Engine` is shown it lives here, so the two cannot drift apart.
pub(crate) struct SimCore<MarketKind>
where
    MarketKind: VenueMarketUpdate,
{
    pub(crate) venues: FnvIndexMap<ExchangeIndex, SimVenue>,
    pending: BinaryHeap<Reverse<ScheduledEvent>>,
    /// Monotone across every venue, so two venues booking at one instant still pop in booking
    /// order rather than an arbitrary one.
    seq: u64,
    /// The `Engine`'s clock, shared. Read to stamp each request with the simulated instant the
    /// `Engine` issued it at — the same instant the async client path reads.
    clock: HistoricalClock,
    /// Initial per-venue account snapshots, emitted before anything else.
    pub(crate) seeding: VecDeque<EngineEvent<MarketKind>>,
    /// Ceiling on `since_source`. See [`SimRunner::with_feedback_limit`].
    pub(crate) feedback_limit: usize,
    /// Account deliverables emitted since the last source event, venue feed event or venue wake-up,
    /// or since the source was exhausted.
    ///
    /// The seeding snapshots are not charged against it: they are bounded by the venue count and
    /// precede any feedback there could be.
    pub(crate) since_source: usize,
    /// Per-instrument market state, folded from the source and handed to the venues trading it.
    ///
    /// Keyed by instrument rather than by venue because the market is a property of the instrument:
    /// two venues trading it see one market, and folding the stream once is both cheaper and the
    /// only way they cannot disagree.
    market: FnvHashMap<InstrumentIndex, MarketKind::State>,
    /// The splits `market` is restated for.
    splits: FoldedSplits<MarketKind::State>,
    /// Each venue's queued wake-up for its own next deadline.
    pub(crate) wakeups: Wakeups,
    /// The opens of each cancel-then-open group held for each venue, as its `ExecutionManager`
    /// would hold them.
    held: FnvHashMap<ExchangeIndex, HeldGroups<ExchangeId, InstrumentNameExchange>>,
    /// A source event already routed to the venues and not yet shown to the `Engine`, because it
    /// released a held market order whose fill must be shown first, with the `(time, class)` it
    /// is ordered by. See [`Routed::AfterReleased`].
    deferred: Option<((Timestamp, u8), EngineEvent<MarketKind>)>,
    /// The clock's instant when this was built, which nothing in the venue feed may precede.
    session_start: Timestamp,
    /// What the venue feed has given the venues, if there is one.
    venue_feed: VenueFeedLog,
}

/// Manual because a derive would demand `MarketKind: Debug`, which the queued events need only to
/// be counted, not printed.
impl<MarketKind> std::fmt::Debug for SimCore<MarketKind>
where
    MarketKind: VenueMarketUpdate,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimCore")
            .field("venues", &self.venues.keys().collect::<Vec<_>>())
            .field("pending", &self.pending.len())
            .field("seq", &self.seq)
            .field("clock", &self.clock)
            .field("seeding", &self.seeding.len())
            .field("feedback_limit", &self.feedback_limit)
            .field("since_source", &self.since_source)
            .finish()
    }
}

impl<MarketKind> SimCore<MarketKind>
where
    MarketKind: VenueMarketUpdate,
{
    /// Queue each venue's seeding snapshot, stamped at `clock`'s instant, and each venue's first
    /// deadline. See [`SimRunner::new`].
    pub(crate) fn new(
        venues: FnvIndexMap<ExchangeIndex, SimVenue>,
        clock: HistoricalClock,
        feedback_limit: usize,
    ) -> Result<Self, SimFault> {
        let time_engine_start = clock.time();

        let venues = with_histories_counted(venues, time_engine_start).map_err(SimFault)?;

        let seeding = venues
            .values()
            .map(|slot| {
                // Asked for every instrument, the venue names none it could refuse.
                let mut snapshot = slot.venue.account_snapshot(&[], &[]).map_err(|error| {
                    SimFault(format!(
                        "could not read the venue's initial account: {error}"
                    ))
                })?;
                for balance in &mut snapshot.balances {
                    balance.time_exchange = time_engine_start;
                }

                let snapshot = UnindexedAccountEvent {
                    exchange: slot.venue.exchange,
                    kind: AccountEventKind::Snapshot(snapshot),
                };

                index_account_event(&slot.indexer, snapshot)
            })
            .collect::<Result<_, _>>()?;

        let mut pending = BinaryHeap::new();
        let mut seq = 0;
        let mut wakeups = Wakeups::new(time_engine_start);
        for (exchange, slot) in &venues {
            wakeups.arm(&mut pending, &mut seq, *exchange, &slot.venue);
        }

        Ok(Self {
            venues,
            pending,
            seq,
            clock,
            seeding,
            feedback_limit,
            since_source: 0,
            market: FnvHashMap::default(),
            splits: FoldedSplits::default(),
            wakeups,
            held: FnvHashMap::default(),
            deferred: None,
            session_start: time_engine_start,
            venue_feed: VenueFeedLog::default(),
        })
    }

    /// Queue every request the `Engine` has issued since the last drain. See [`drain_requests`].
    pub(crate) fn drain_requests(&mut self) -> Result<RequestDrain, SimFault> {
        drain_requests(
            &mut self.venues,
            &mut self.held,
            &mut self.pending,
            &mut self.seq,
            &self.clock,
        )
    }

    /// Whether the queue's earliest entry comes due at or before `ordering`, the `(time, class)` of
    /// the next source event.
    pub(crate) fn leads(&self, ordering: (Timestamp, u8)) -> bool {
        self.pending
            .peek()
            .is_some_and(|Reverse(next)| (next.time, next.class) <= ordering)
    }

    /// Whether the queue's earliest entry comes due at or before `time`.
    pub(crate) fn due_by(&self, time: Timestamp) -> bool {
        self.pending
            .peek()
            .is_some_and(|Reverse(next)| next.time <= time)
    }

    /// Whether emitting the queue's head would exceed the feedback budget. See [`check_feedback`].
    pub(crate) fn check_feedback(&self) -> Option<RustradeError> {
        check_feedback(
            &self.venues,
            &self.pending,
            self.since_source,
            self.feedback_limit,
        )
    }

    /// Pop the queue's head, charging an emitted deliverable to the feedback budget and starting a
    /// fresh one when a venue is woken at its own deadline. See [`step`].
    pub(crate) fn pop(&mut self) -> Result<Step<MarketKind>, SimFault> {
        let popped = step(
            &mut self.venues,
            &mut self.held,
            &mut self.pending,
            &mut self.seq,
            &mut self.wakeups,
        )?;

        match &popped {
            Step::Emitted(_) => self.since_source += 1,
            // A venue was woken at its own deadline, which moved simulated time forward as a source
            // event does, so what it produces starts a fresh budget. A gap in the source spanning
            // many charges is not a feedback cycle.
            Step::Woken => self.since_source = 0,
            Step::Acted | Step::Empty => {}
        }

        Ok(popped)
    }

    /// Account for a source event about to be shown to the `Engine`: it starts a fresh feedback
    /// budget, and its market data reaches the venues first. See [`route_market`].
    ///
    /// Returns the event when it is to be shown now, and `None` when it was held back behind what
    /// it released, to be shown by [`take_deferred`](Self::take_deferred), or is one the venue
    /// tells the `Engine` of, in the queue.
    pub(crate) fn route_source(
        &mut self,
        time: Timestamp,
        event: EngineEvent<MarketKind>,
    ) -> Result<Option<EngineEvent<MarketKind>>, RouteFault> {
        // A source event is the only thing that proves simulated time is advancing.
        self.since_source = 0;

        let routed = route_market(
            &mut self.venues,
            &mut self.market,
            &mut self.splits,
            &mut self.pending,
            &mut self.seq,
            &mut self.wakeups,
            time,
            &event,
        )?;

        Ok(match routed {
            Routed::Now => Some(event),
            Routed::FromVenue => {
                // The Engine's clock moves to each event it is shown. It is not shown this one, and
                // a command at the same instant, next in the source, is sent at that instant.
                self.clock.advance_to(time);
                None
            }
            Routed::AfterReleased => {
                debug_assert!(
                    self.deferred.is_none(),
                    "a second source event was routed while one was still held back"
                );
                self.deferred = Some(((time, source_class(&event)), event));
                None
            }
        })
    }

    /// Hands an event of the venue feed to the venues, as a source event is, without showing it to
    /// the `Engine`. The caller has checked its order with [`VenueFeedLog::advance`].
    ///
    /// A bar that releases a held market order needs no holding back: it is never shown, and the
    /// fill is queued for its own instant.
    pub(crate) fn route_venue_event(
        &mut self,
        event: &MarketEvent<InstrumentIndex, MarketKind>,
    ) -> Result<(), SimFault> {
        // It moves simulated time forward as a source event does.
        self.since_source = 0;

        let applied = apply_to_venues(
            &mut self.venues,
            &mut self.market,
            &mut self.pending,
            &mut self.seq,
            &mut self.wakeups,
            event,
        )?;
        self.venue_feed.record(
            event.instrument,
            event.time_exchange,
            &applied.observation,
            applied.reached,
            applied.takes_print,
        );

        Ok(())
    }

    /// Checks a source event about to be routed against the venue feed, if there is one: see
    /// [`VenueFeedLog::judge`].
    pub(crate) fn judge_against_venue_feed(
        &mut self,
        event: &EngineEvent<MarketKind>,
    ) -> Result<(), VenueFeedError> {
        if !self.venue_feed.is_supplied() {
            return Ok(());
        }
        let EngineEvent::Market(MarketStreamEvent::Item(event)) = event else {
            return Ok(());
        };
        // Read against an empty state, not the one folded so far: that one drops a bar with no
        // period closing where the feed's last did, which is the very bar to report.
        match MarketKind::bar(&MarketKind::State::default(), event) {
            Some(bar) => self
                .venue_feed
                .judge(event.instrument, event.time_exchange, &bar),
            None => Ok(()),
        }
    }

    /// The source event held back behind what it released, once nothing in the queue is due
    /// before it, or `None`. See [`Routed::AfterReleased`].
    ///
    /// The caller shows it to the `Engine` before drawing anything else from its source: it came
    /// first, and it is due no later than the next.
    pub(crate) fn take_deferred(&mut self) -> Option<EngineEvent<MarketKind>> {
        let (ordering, _) = self.deferred.as_ref()?;
        if self.leads(*ordering) {
            return None;
        }
        self.deferred.take().map(|(_, event)| event)
    }

    /// Whether a source event is held back. While one is, the queue leads the source.
    pub(crate) fn has_deferred(&self) -> bool {
        self.deferred.is_some()
    }

    /// Retires every market order a venue still holds for a next bar or a fresh observation, now
    /// that nothing is left to release it, and schedules what that owes. Returns whether anything
    /// was scheduled.
    ///
    /// Stamped at the latest instant the run reached, the `Engine`'s clock or the venue's own, and
    /// delivered one `from_venue` leg later, as anything else a venue does unrequested is.
    pub(crate) fn expire_held(&mut self) -> Result<bool, SimFault> {
        let now = self.clock.time();
        let mut scheduled = false;

        for (exchange, slot) in self.venues.iter_mut() {
            let time = now.max(slot.venue.time_exchange());
            let events = slot.venue.expire_held(time);
            if events.is_empty() {
                continue;
            }

            let delivers = checked_offset(
                time,
                slot.from_venue,
                "a held market order expiring at the end of the data",
            )?;
            schedule_events(
                &mut self.pending,
                &mut self.seq,
                *exchange,
                delivers,
                events,
            );
            scheduled = true;
        }

        Ok(scheduled)
    }

    /// Discard everything still scheduled: the run is over without being drained.
    pub(crate) fn abandon(&mut self) {
        self.pending = BinaryHeap::new();
        self.deferred = None;
    }
}

/// Folds one source event into per-instrument market state, hands it to every venue trading it,
/// and schedules whatever resting orders it filled.
///
/// A [`CorporateAction`](EngineEvent::CorporateAction) is handed to the venues too: see
/// [`route_corporate_action`]. Anything else that is not a market data item is ignored, an account
/// event or a command, except a reconnect. A reconnect carries no price, and is deliberately *not*
/// treated as clearing the market: a gap in a feed does not mean the instrument stopped having a
/// price, and a venue that forgot its market on every reconnect would refuse to match orders it
/// should have matched. It does say that nothing more is arriving from its exchange, so each venue
/// marks the instruments it trades whose market data comes from that exchange with
/// [`SimulatedVenue::mark_market_stale`] at `time`, the instant the source carried it at. Only
/// [`StaleMarketPolicy::Wait`](rustrade_execution::fill::StaleMarketPolicy::Wait) reads the mark.
/// The end of the data needs no mark: nothing arrives after it, and
/// [`expire_held`](SimCore::expire_held) retires what is still held.
///
/// A venue whose exchange does not list the instrument is skipped, so a runner driving several
/// venues never leaks one exchange's prices into another's view, even when both list the same
/// exchange-native name.
///
/// # A tick-caused fill pays one latency leg, not two
/// `to_venue` is the delay from the `Engine` issuing a request to the venue acting on it. Nothing
/// was issued here — the market moved and the venue acted on its own book — so there is no such
/// leg to pay, and the fill becomes visible at `time_exchange + from_venue`. Charging both would
/// model a round trip that never happened, and at `from_venue = 0` the fill is delivered
/// immediately after the tick that caused it, which is what marks the position it opens to that
/// tick's price.
///
/// # A bar that releases a held market order is shown after what it released
/// Returns [`Routed::AfterReleased`] when the event is a bar that releases a market order a venue
/// was holding for it — see [`MarketOrderTiming::NextBar`] — [`Routed::FromVenue`] for a corporate
/// action a venue has, and [`Routed::Now`] otherwise. See
/// `A bar that fills a held market order` in [`SimRunner`]'s `# Ordering contract`.
///
/// [`MarketOrderTiming::NextBar`]: rustrade_execution::fill::MarketOrderTiming::NextBar
fn route_market<MarketKind>(
    venues: &mut FnvIndexMap<ExchangeIndex, SimVenue>,
    market: &mut FnvHashMap<InstrumentIndex, MarketKind::State>,
    splits: &mut FoldedSplits<MarketKind::State>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    wakeups: &mut Wakeups,
    time: Timestamp,
    event: &EngineEvent<MarketKind>,
) -> Result<Routed, RouteFault>
where
    MarketKind: VenueMarketUpdate,
{
    let event = match event {
        EngineEvent::Market(MarketStreamEvent::Item(event)) => event,
        EngineEvent::Market(MarketStreamEvent::Reconnecting(data_exchange)) => {
            for slot in venues.values_mut() {
                for name in slot.indexer.map.own_instruments_priced_from(*data_exchange) {
                    slot.venue.mark_market_stale(name, time);
                }
            }
            return Ok(Routed::Now);
        }
        EngineEvent::CorporateAction {
            id,
            instrument,
            kind,
            policy,
            effective_time,
        } => {
            return route_corporate_action::<MarketKind>(
                venues,
                market,
                splits,
                pending,
                seq,
                wakeups,
                id,
                *instrument,
                kind,
                *policy,
                *effective_time,
            );
        }
        _ => return Ok(Routed::Now),
    };

    Ok(apply_to_venues(venues, market, pending, seq, wakeups, event)?.routed)
}

/// What [`apply_to_venues`] did with one market event.
struct Applied {
    /// When the event is to be shown to the `Engine`, if it is one to show.
    routed: Routed,
    /// What the venues were given.
    observation: MarketObservation,
    /// Whether any venue lists the instrument.
    reached: bool,
    /// Whether that venue takes a trade print as evidence for resting orders. See
    /// [`SimulatedVenue::takes_print`].
    takes_print: bool,
}

/// Folds one market event into its instrument's state, hands it to every venue listing the
/// instrument, and schedules what that filled. See [`route_market`].
fn apply_to_venues<MarketKind>(
    venues: &mut FnvIndexMap<ExchangeIndex, SimVenue>,
    market: &mut FnvHashMap<InstrumentIndex, MarketKind::State>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    wakeups: &mut Wakeups,
    event: &MarketEvent<InstrumentIndex, MarketKind>,
) -> Result<Applied, SimFault>
where
    MarketKind: VenueMarketUpdate,
{
    let state = market.entry(event.instrument).or_default();
    let observation = market::observe(state, event);
    let mut routed = Routed::Now;
    let mut reached = false;
    let mut takes_print = false;

    for (exchange, slot) in venues.iter_mut() {
        // The index holds every exchange's instruments, so a name lookup alone would succeed for
        // all of them: only an instrument listed on this venue's own exchange is its to trade.
        let Some(name) = slot
            .indexer
            .map
            .find_own_instrument_name_exchange(event.instrument)
        else {
            continue;
        };

        reached = true;
        takes_print |= slot.venue.takes_print(&observation.snapshot);

        // Cloned because `apply_market` keys on the owned name; the map borrow ends here.
        let name = name.clone();
        if slot
            .venue
            .fills_ahead_of(&name, &observation, event.time_exchange)
        {
            routed = Routed::AfterReleased;
        }
        let fills = slot
            .venue
            .apply_market(&name, observation, event.time_exchange);

        // A fill can open or close a position, and the venue's first market starts its clock, so
        // either can move its next deadline.
        wakeups.arm(pending, seq, *exchange, &slot.venue);

        if fills.is_empty() {
            continue;
        }

        let delivers = checked_offset(
            event.time_exchange,
            slot.from_venue,
            "a resting fill arriving at the Engine",
        )?;

        schedule_events(pending, seq, *exchange, delivers, fills);
    }

    Ok(Applied {
        routed,
        observation,
        reached,
        takes_print,
    })
}

/// Hands a corporate action to every venue whose own exchange lists `instrument`, with
/// [`SimulatedVenue::apply_corporate_action`] under the event's `policy`, and schedules what each
/// caused, one `from_venue` leg after the venue's clock then, as a tick-caused fill is.
///
/// A venue that has the action announces it first among those, and the `Engine` applies it from
/// that event, so [`Routed::FromVenue`]: it then stands between the fills and reports from before
/// it, already in the queue, and those from after it. Returns [`Routed::Now`] where no venue has
/// it: the `Engine` then hears of it from the source, and refuses one a venue refused.
///
/// When a venue applies it, the market folded so far for `instrument`, and for each option the split
/// adjusts, is restated with [`FoldSplit`], as the venue restates the market it holds, and taken
/// back when the split is undone. The next event then adds to a fold on the scale it is on.
///
/// # Errors
/// [`RouteFault::Diverged`] if a venue refuses an action the `Engine` would apply: see
/// [`engine_refuses_too`].
#[allow(clippy::too_many_arguments)] // The queue's parts, borrowed apart as `route_market` borrows them.
fn route_corporate_action<MarketKind>(
    venues: &mut FnvIndexMap<ExchangeIndex, SimVenue>,
    market: &mut FnvHashMap<InstrumentIndex, MarketKind::State>,
    splits: &mut FoldedSplits<MarketKind::State>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    wakeups: &mut Wakeups,
    id: &SmolStr,
    instrument: InstrumentIndex,
    kind: &CorporateActionKind,
    policy: SplitRoundingPolicy,
    effective_time: Timestamp,
) -> Result<Routed, RouteFault>
where
    MarketKind: VenueMarketUpdate,
{
    let mut routed = Routed::Now;
    for (exchange, slot) in venues.iter_mut() {
        let Some(name) = slot
            .indexer
            .map
            .find_own_instrument_name_exchange(instrument)
        else {
            continue;
        };

        let action = VenueCorporateAction::new(
            id.clone(),
            name.clone(),
            kind.clone(),
            policy,
            effective_time,
        );
        let outcome = slot.venue.apply_corporate_action(&action, effective_time);
        match outcome.response {
            CorporateActionResponse::Refused(refusal) if engine_refuses_too(refusal) => {}
            CorporateActionResponse::Refused(refusal) => {
                return Err(RouteFault::Diverged(
                    RustradeError::CorporateActionRefused {
                        exchange: slot.indexer.map.exchange.value,
                        instrument: action.instrument,
                        id: action.id,
                        time: effective_time,
                        refusal,
                    },
                ));
            }
            _ => routed = Routed::FromVenue,
        }
        if outcome.response == CorporateActionResponse::Applied
            && let Some(split) = FoldSplit::new(&slot.indexer.map, instrument, kind, effective_time)
        {
            splits.restate::<MarketKind>(instrument, id, &split, market);
        }

        // The action moves the venue's clock, and cancelling an order can end a loan, so either
        // can move its next deadline.
        wakeups.arm(pending, seq, *exchange, &slot.venue);

        if outcome.events.is_empty() {
            continue;
        }

        // From the venue's clock, not `effective_time`: a source may give the action later than it
        // took effect, and a fill the venue made in between is ahead of it in the queue.
        let delivers = checked_offset(
            slot.venue.time_exchange(),
            slot.from_venue,
            "what a corporate action caused arriving at the Engine",
        )?;

        schedule_events(pending, seq, *exchange, delivers, outcome.events);
    }

    Ok(routed)
}

/// Whether the `Engine` refuses an action for the reason a venue did, whatever either holds. Both
/// then change nothing, and the run can go on.
///
/// Any other refusal ends the run, a reason added later included, so that none leaves the two sides
/// apart. Most depend on what the venue holds. `UnknownInstrument` does not, but only a venue whose
/// index lists the instrument is asked, so a venue that does not know it is out of step with the
/// `Engine`. One that cannot undo a split ends it too: the `Engine` most likely cannot either, but
/// a fill still on its way to the `Engine` is one only the venue has seen.
///
/// `KindNotSupported` belongs here only while the `Engine` and the venue model the same kinds.
fn engine_refuses_too(refusal: CorporateActionRefusal) -> bool {
    matches!(
        refusal,
        CorporateActionRefusal::InstrumentKindNotSupported
            | CorporateActionRefusal::KindNotSupported
            | CorporateActionRefusal::AmbiguousSplitTarget
    )
}

/// Decide whether emitting another account deliverable would exceed the feedback budget.
///
/// Returns the error to abandon the run with, or `None` to proceed. `None` on an empty queue or an
/// unregistered venue is deliberate: neither can emit anything, and [`step`] already owns the
/// diagnostic for the latter.
///
/// # An action at the head is not what the budget counts
/// The budget counts what the `Engine` is *shown*, so a venue-bound action is let through: it
/// emits nothing, and reporting against it would name a request rather than the deliverable the
/// run stopped on. It cannot defer the guard indefinitely either. A request produces at least a
/// response, so the head becomes a deliverable within one step. A wake-up produces no response,
/// but each one that acts leaves the venue's next deadline strictly later, and only a deadline
/// queues one, so a run of wake-ups at one instant ends.
fn check_feedback(
    venues: &FnvIndexMap<ExchangeIndex, SimVenue>,
    pending: &BinaryHeap<Reverse<ScheduledEvent>>,
    since_source: usize,
    limit: usize,
) -> Option<RustradeError> {
    if since_source < limit {
        return None;
    }

    let Reverse(next) = pending.peek()?;

    if matches!(next.payload, Payload::Act(_) | Payload::Answer { .. }) {
        return None;
    }

    Some(RustradeError::SimFeedbackLoop {
        exchange: venues.get(&next.exchange)?.venue.exchange,
        time: next.time,
        limit,
    })
}

impl<Source, MarketKind> FusedStream for SimRunner<Source, MarketKind>
where
    Source: Stream<Item = Timed<EngineEvent<MarketKind>>>,
    MarketKind: VenueMarketUpdate,
{
    /// Terminated exactly once a poll has returned `Ready(None)`, which is the latch `poll_next`
    /// sets — so this cannot drift from the stream's actual behaviour.
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

/// Whether a drain observed a request that abandons everything still scheduled.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RequestDrain {
    Continue,
    Abandon,
}

/// Queue every request the `Engine` has issued at the instant its venue will act on it.
///
/// Nothing is booked here. A request is indexed, stamped `now + to_venue`, and pushed onto the
/// same queue the venues' output waits in, so that [`act`] runs it against the market as of its
/// own arrival instant rather than as of the instant it was sent — see [`SimRunner`]'s
/// `# A request is booked when it arrives`.
///
/// # Indexed here, acted on later
/// Translating the keys at this point keeps the panic on the poll that observed the request, where
/// the `Engine` call that produced it is still the nearest thing in the stack trace. It also keeps
/// [`Action`] free of the `Engine`'s index types, so nothing in the queue needs a venue to be
/// interpreted.
///
/// # Why `rx.rx.try_recv()` rather than the receiver's `Iterator`
/// [`UnboundedRx`]'s `Iterator` blocks until a message arrives on a channel that is empty but
/// still connected — which is the normal state here, on every poll, for every venue that was not
/// just sent a request.
fn drain_requests(
    venues: &mut FnvIndexMap<ExchangeIndex, SimVenue>,
    held: &mut FnvHashMap<ExchangeIndex, HeldGroups<ExchangeId, InstrumentNameExchange>>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    clock: &HistoricalClock,
) -> Result<RequestDrain, SimFault> {
    let now = clock.time();
    let mut drain = RequestDrain::Continue;

    for (exchange, slot) in venues.iter_mut() {
        while let Ok(request) = slot.request_rx.rx.try_recv() {
            // One arrival instant per request, so the venue's ledger and the events describing it
            // agree on when it happened.
            let arrives = checked_offset(now, slot.to_venue, "a request arriving at the venue")?;

            let action = match request {
                // This runner already owes the Engine every scheduled deliverable and ends only
                // once it has emitted them, so a graceful drain has nothing left to ask for. The
                // Engine sends one in reply to the `Shutdown::AfterDrain` this runner itself emits
                // on source exhaustion; see the type's `# Termination`.
                ExecutionRequest::Drain => continue,
                ExecutionRequest::Shutdown => {
                    drain = RequestDrain::Abandon;
                    continue;
                }
                ExecutionRequest::Open(request) => {
                    Action::Open(index_request(&slot.indexer, &request, "open")?)
                }
                ExecutionRequest::Cancel(request) => {
                    let request = index_request(&slot.indexer, &request, "cancel")?;
                    // A held open has not left: answered at once, never sent, as the
                    // `ExecutionManager` answers it.
                    if held.get_mut(exchange).is_some_and(|held| {
                        held.withdraw(&request.key.cid, &request.key.instrument)
                            .is_some()
                    }) {
                        push_withdrawn(pending, seq, now, *exchange, request);
                        continue;
                    }
                    Action::Cancel(request)
                }
                ExecutionRequest::Amend(request) => {
                    Action::Amend(index_request(&slot.indexer, &request, "amend")?)
                }
                ExecutionRequest::CancelThenOpen(group) => {
                    let CancelThenOpen {
                        cancels,
                        opens,
                        on_cancel_failure,
                        ..
                    } = group;
                    let mut cancels = cancels
                        .iter()
                        .map(|cancel| index_request(&slot.indexer, cancel, "cancel"))
                        .collect::<Result<Vec<_>, _>>()?;
                    let opens = opens
                        .iter()
                        .map(|open| index_request(&slot.indexer, open, "open"))
                        .collect::<Result<_, _>>()?;

                    // A cancel of a held open is answered at once, never sent, and the group
                    // takes the open's place behind its group's cancels.
                    let held = held.entry(*exchange).or_default();
                    let (withdrawn, inherited) = held.withdraw_cancels(&mut cancels);
                    for cancel in withdrawn {
                        push_withdrawn(pending, seq, now, *exchange, cancel);
                    }

                    match held.hold(opens, on_cancel_failure, cancels.len(), inherited) {
                        // Nothing to wait on: the opens go now, as the `ExecutionManager`
                        // sends them. The `Engine` refuses such a group.
                        Hold::Send(opens) => {
                            for open in opens {
                                push(
                                    pending,
                                    seq,
                                    arrives,
                                    CLASS_ACTION,
                                    *exchange,
                                    Payload::Act(Action::Open(open)),
                                );
                            }
                            continue;
                        }
                        // Waits only on groups already held: nothing to send.
                        Hold::Held(_) if cancels.is_empty() => continue,
                        Hold::Held(group) => Action::CancelThenOpen { cancels, group },
                    }
                }
            };

            push(
                pending,
                seq,
                arrives,
                CLASS_ACTION,
                *exchange,
                Payload::Act(action),
            );
        }
    }

    Ok(drain)
}

/// Index one request the `Engine` sent, owning its instrument name.
///
/// # Errors
/// A [`SimFault`] if its key is not configured for the venue.
fn index_request<Kind>(
    indexer: &AccountEventIndexer,
    request: &OrderEvent<Kind, ExchangeIndex, InstrumentIndex>,
    kind: &str,
) -> Result<OrderEvent<Kind, ExchangeId, InstrumentNameExchange>, SimFault>
where
    Kind: Clone,
{
    indexer
        .order_request(request)
        .map(OrderEvent::into_owned_instrument)
        .map_err(|error| {
            SimFault(format!(
                "received {kind} request for non-configured key: {error}"
            ))
        })
}

/// Run one request against its venue, scheduling everything that comes back.
///
/// Called only from [`step`], and only once the queue has established that `time` is the earliest
/// instant anything is due at — so every market event up to `time` has already been routed and the
/// venue's book is the one this request actually arrives to.
///
/// The venue's clock is advanced first, which is what makes a deadline an unconditional cutoff: an
/// order whose [`TimeInForce::GoodTillDate`] deadline has been reached is retired before the
/// request is served, so a cancel for it is answered `OrderAlreadyExpired` rather than succeeding.
/// A venue is normally woken at each deadline already (see [`SimRunner`]'s
/// `# A venue's own deadlines`), so this catches only one reached at this very instant. Nothing
/// requested those expiries, or the holding costs the advance charges, so they pay `from_venue`
/// alone — the same one leg a tick-caused fill pays — and are scheduled ahead of this request's
/// own response, which they precede in fact as well as in the queue.
///
/// A [`Action::Wake`] moves the clock and does nothing else, and only if it is the venue's earliest
/// queued wake-up — see [`Wakeups`]. Every action ends by re-reading the venue's next deadline.
///
/// Returns whether a wake-up moved the venue's clock.
///
/// # Errors
/// A [`SimFault`] if `exchange` is not registered, or if a simulated timestamp overflows — see
/// [`SimRunner`]'s `# Panics`.
///
/// [`TimeInForce::GoodTillDate`]: rustrade_execution::order::TimeInForce::GoodTillDate
fn act(
    venues: &mut FnvIndexMap<ExchangeIndex, SimVenue>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    wakeups: &mut Wakeups,
    exchange: ExchangeIndex,
    time: Timestamp,
    action: Action,
) -> Result<bool, SimFault> {
    let slot = venues.get_mut(&exchange).ok_or_else(|| {
        SimFault(format!(
            "scheduled an action for an unregistered venue: {exchange}"
        ))
    })?;

    let woken = matches!(action, Action::Wake);
    if woken && !wakeups.take(exchange, time) {
        return Ok(false);
    }

    let delivers = checked_offset(
        time,
        slot.from_venue,
        "a venue response arriving at the Engine",
    )?;

    schedule_events(
        pending,
        seq,
        exchange,
        delivers,
        slot.venue.advance_time(time),
    );

    match action {
        Action::Open(request) => {
            let deadline = request
                .state
                .cancel_after
                .map(|after| (request.key.clone(), after));
            let outcome = slot.venue.open_order(request);
            if let Some((key, after)) = deadline
                && !outcome.response.state.has_ended()
            {
                schedule_deadline(pending, seq, exchange, time, slot.to_venue, key, after);
            }
            schedule(
                pending,
                seq,
                exchange,
                delivers,
                outcome,
                Deliverable::OpenResponse,
            );
        }
        Action::Cancel(request) => schedule(
            pending,
            seq,
            exchange,
            delivers,
            slot.venue.cancel_order(request),
            Deliverable::CancelResponse,
        ),
        // Checked against what the venue declares first, as the `ExecutionManager` checks a
        // live client's.
        Action::Amend(request) => {
            let outcome = match slot.venue.amend_support().permits(&request.state) {
                Ok(()) => slot.venue.amend_order(request),
                Err(refusal) => VenueOutcome {
                    events: Vec::new(),
                    response: UnindexedOrderResponseAmend {
                        key: request.key,
                        state: Err(OrderError::AmendRefused(refusal)),
                    },
                },
            };
            schedule(
                pending,
                seq,
                exchange,
                delivers,
                outcome,
                Deliverable::AmendResponse,
            );
        }
        Action::CancelThenOpen { cancels, group } => {
            for cancel in cancels {
                let cid = cancel.key.cid.clone();
                let outcome = slot.venue.cancel_order(cancel);
                // Any error fails the cancel: see `OnCancelFailure`.
                let failed = outcome.response.state.is_err();
                schedule(
                    pending,
                    seq,
                    exchange,
                    delivers,
                    outcome,
                    Deliverable::CancelResponse,
                );
                // Ahead of the answer it records, being class `CLASS_ACTION`: see `Payload::Answer`.
                push(
                    pending,
                    seq,
                    delivers,
                    CLASS_ACTION,
                    exchange,
                    Payload::Answer { group, cid, failed },
                );
            }
        }

        // The clock is all a wake-up moves, and it has moved.
        Action::Wake => {}
    }

    wakeups.arm(pending, seq, exchange, &slot.venue);
    Ok(woken)
}

/// Act on what `exchange`'s held groups release at `time`, when a cancel's answer reaches the
/// `Engine` side: each open sent arrives one more trip to the venue later, and each open dropped is
/// answered at once, after the cancel's answer.
///
/// # Errors
/// A [`SimFault`] if `exchange` is not registered, or if a simulated timestamp overflows.
fn release_held(
    venues: &FnvIndexMap<ExchangeIndex, SimVenue>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    exchange: ExchangeIndex,
    time: Timestamp,
    releases: Vec<Release<ExchangeId, InstrumentNameExchange>>,
) -> Result<(), SimFault> {
    if releases.is_empty() {
        return Ok(());
    }
    let slot = venues.get(&exchange).ok_or_else(|| {
        SimFault(format!(
            "released a held group for an unregistered venue: {exchange}"
        ))
    })?;
    let arrives = checked_offset(
        time,
        slot.to_venue,
        "an open held behind a cancel arriving at the venue",
    )?;
    for release in releases {
        match release {
            Release::Send(opens) => {
                for open in opens {
                    push(
                        pending,
                        seq,
                        arrives,
                        CLASS_ACTION,
                        exchange,
                        Payload::Act(Action::Open(open)),
                    );
                }
            }
            Release::Drop { opens, cancel } => {
                for open in opens {
                    push(
                        pending,
                        seq,
                        time,
                        CLASS_ACCOUNT,
                        exchange,
                        Payload::Deliver(Deliverable::OpenResponse(dropped_open(
                            open,
                            cancel.clone(),
                        ))),
                    );
                }
            }
        }
    }
    Ok(())
}

/// Answer `request`, a cancel of a held open, at `time`, the instant the `Engine` issued it:
/// cancelled, never sent. See [`cancelled_unsent`].
fn push_withdrawn(
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    time: Timestamp,
    exchange: ExchangeIndex,
    request: OrderRequestCancel<ExchangeId, InstrumentNameExchange>,
) {
    let OrderRequestCancel { key, state: _ } = request;
    push(
        pending,
        seq,
        time,
        CLASS_ACCOUNT,
        exchange,
        Payload::Deliver(Deliverable::CancelResponse(cancelled_unsent(key, time))),
    );
}

/// Queue `payload`, owed to or by `exchange`, at `time` in `class`, under the next `seq`.
///
/// Every entry goes through here, so no two share a `seq` and entries at one instant and class pop
/// in the order they were queued.
fn push(
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    time: Timestamp,
    class: u8,
    exchange: ExchangeIndex,
    payload: Payload,
) {
    pending.push(Reverse(ScheduledEvent {
        time,
        class,
        seq: *seq,
        exchange,
        payload,
    }));
    *seq += 1;
}

/// Apply a simulated latency offset, refusing to schedule an event before its own cause.
///
/// The async driver falls back to the unoffset instant on overflow, which schedules a response at
/// or before the request that provoked it — an ordering the rest of this type guarantees cannot
/// happen. A timestamp that cannot absorb a millisecond offset is a corrupt dataset, so it is
/// reported rather than absorbed.
fn checked_offset(
    time: Timestamp,
    offset: SignedDuration,
    what: &str,
) -> Result<Timestamp, SimFault> {
    time.checked_add(offset).map_err(|_| {
        SimFault(format!(
            "cannot represent the simulated time of {what}: {time} + {offset}"
        ))
    })
}

/// Push everything one request owes onto the queue: its account events, then its response.
///
/// The response goes last and each item takes its own `seq`, so "the `Engine` has the response"
/// implies "the `Engine` has already seen every account event for that order".
///
/// `wrap` erases the response type at the queue rather than at the venue, which is what lets opens
/// and cancels — whose responses have nothing in common — share one queue.
fn schedule<Response>(
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    exchange: ExchangeIndex,
    time: Timestamp,
    outcome: VenueOutcome<Response>,
    wrap: fn(Response) -> Deliverable,
) {
    let VenueOutcome { events, response } = outcome;

    schedule_events(pending, seq, exchange, time, events);

    push(
        pending,
        seq,
        time,
        CLASS_ACCOUNT,
        exchange,
        Payload::Deliver(wrap(response)),
    );
}

/// Queue the deadline of an open with a `cancel_after`, acted on at `arrived` after `to_venue`.
///
/// The `ExecutionManager` starts the timer when it sends the open, so the deadline is
/// `cancel_after` after the open left, `arrived - to_venue`. One shorter than the trip to the
/// venue is queued at `arrived` instead, since nothing can be queued before the instant being
/// acted on. The `Engine` then holds the order for its acknowledgement either way, so it is
/// cancelled at the same instant. A deadline past what [`Timestamp`] holds is never reached,
/// so it is not queued.
fn schedule_deadline(
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    exchange: ExchangeIndex,
    arrived: Timestamp,
    to_venue: SignedDuration,
    key: UnindexedOrderKey,
    cancel_after: std::time::Duration,
) {
    let Some(due) = SignedDuration::try_from(cancel_after)
        .ok()
        .and_then(|after| after.checked_sub(to_venue))
        .and_then(|offset| arrived.checked_add(offset.max(SignedDuration::ZERO)).ok())
    else {
        return;
    };
    push(
        pending,
        seq,
        due,
        CLASS_DEADLINE,
        exchange,
        Payload::Deliver(Deliverable::Account(UnindexedAccountEvent {
            exchange: key.exchange,
            kind: AccountEventKind::OrderDeadline(OrderDeadline::new(key, due)),
        })),
    );
}

/// Push account events onto the queue, in the order the venue gave them.
///
/// Split out of [`schedule`] because a fill caused by a market event has no response to accompany
/// it: nothing requested it, so there is nobody to answer. Giving [`schedule`] an
/// `Option<Response>` instead would make every request-driven caller state that it does have one.
fn schedule_events(
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    exchange: ExchangeIndex,
    time: Timestamp,
    events: Vec<UnindexedAccountEvent>,
) {
    for event in events {
        push(
            pending,
            seq,
            time,
            CLASS_ACCOUNT,
            exchange,
            Payload::Deliver(Deliverable::Account(event)),
        );
    }
}

/// What one pop from the queue did.
///
/// Popping used to mean emitting: the queue held only deliverables, so an entry and an
/// [`EngineEvent`] were the same thing. Now that a venue-bound action waits in the same queue, a
/// pop can advance the simulation without producing anything for the `Engine`, and the caller has
/// to be able to tell that from an empty queue — otherwise a run ends with its last orders
/// unbooked.
#[derive(Debug)]
// The large variant is the point: this is a return value, destructured at its single call site and
// either handed straight to `Poll::Ready` or dropped. Boxing it would buy stack bytes that
// `Poll::Ready(Some(event))` immediately re-materialises, and charge a heap allocation for every
// event a run emits.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Step<MarketKind> {
    /// A deliverable was popped and indexed.
    Emitted(EngineEvent<MarketKind>),
    /// An action was popped and run against its venue. Nothing to emit; poll again.
    Acted,
    /// A wake-up was popped and moved its venue's clock to the venue's own deadline. Nothing to
    /// emit; poll again.
    Woken,
    /// The queue is empty.
    Empty,
}

/// Pop the earliest queue entry: emit it if the `Engine` is owed it, run it if a venue is.
///
/// # Errors
/// A [`SimFault`] if the entry's venue is absent, or if a deliverable's keys are absent from that
/// venue's index — see [`SimRunner`]'s `# Panics`.
fn step<MarketKind>(
    venues: &mut FnvIndexMap<ExchangeIndex, SimVenue>,
    held: &mut FnvHashMap<ExchangeIndex, HeldGroups<ExchangeId, InstrumentNameExchange>>,
    pending: &mut BinaryHeap<Reverse<ScheduledEvent>>,
    seq: &mut u64,
    wakeups: &mut Wakeups,
) -> Result<Step<MarketKind>, SimFault> {
    let Some(Reverse(ScheduledEvent {
        time,
        class: _,
        seq: _,
        exchange,
        payload,
    })) = pending.pop()
    else {
        return Ok(Step::Empty);
    };

    let payload = match payload {
        Payload::Act(action) => {
            return Ok(
                match act(venues, pending, seq, wakeups, exchange, time, action)? {
                    true => Step::Woken,
                    false => Step::Acted,
                },
            );
        }
        Payload::Answer { group, cid, failed } => {
            let releases = held
                .get_mut(&exchange)
                .ok_or_else(|| {
                    SimFault(format!(
                        "answered a held group's cancel for a venue holding none: {exchange}"
                    ))
                })?
                .answer(group, cid, failed);
            release_held(venues, pending, seq, exchange, time, releases)?;
            return Ok(Step::Acted);
        }
        // Simulated time ends with the last source event, as for a venue's own deadlines: see
        // `SimRunner`'s `# Termination`.
        Payload::Deliver(Deliverable::Account(UnindexedAccountEvent {
            kind: AccountEventKind::OrderDeadline(_),
            ..
        })) if wakeups.stopped => return Ok(Step::Acted),
        Payload::Deliver(payload) => payload,
    };

    let slot = venues.get(&exchange).ok_or_else(|| {
        SimFault(format!(
            "scheduled an event for an unregistered venue: {exchange}"
        ))
    })?;

    Ok(Step::Emitted(match payload {
        Deliverable::Account(event) => index_account_event(&slot.indexer, event)?,
        Deliverable::OpenResponse(order) => {
            let Order {
                key,
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state,
            } = order;

            let key = slot.indexer.order_key(key).map_err(|error| {
                SimFault(format!(
                    "venue returned an open response for a non-configured key: {error}"
                ))
            })?;
            let state = slot.indexer.order_state(state);

            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                exchange: key.exchange,
                kind: AccountEventKind::OrderSnapshot(Snapshot(OrderReport::state_only(Order {
                    key,
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    state,
                }))),
            }))
        }
        Deliverable::CancelResponse(response) => {
            let response = slot
                .indexer
                .order_response_cancel(response)
                .map_err(|error| {
                    SimFault(format!(
                        "venue returned an unindexable cancel response: {error}"
                    ))
                })?;

            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                exchange: response.key.exchange,
                kind: AccountEventKind::OrderCancelled(response),
            }))
        }
        Deliverable::AmendResponse(response) => {
            let response = slot
                .indexer
                .order_response_amend(response)
                .map_err(|error| {
                    SimFault(format!(
                        "venue returned an unindexable amend response: {error}"
                    ))
                })?;

            EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                exchange: response.key.exchange,
                kind: AccountEventKind::OrderAmended(response),
            }))
        }
    }))
}

/// Index one venue account event for the `Engine`.
///
/// # Errors
/// A [`SimFault`] if the event references an exchange, asset or instrument absent from this
/// venue's own index. Every one of them came from the [`IndexedInstruments`] this index was built
/// from, so a failure is a misconfiguration rather than a venue reporting something unexpected —
/// and dropping the event instead would silently lose a fill.
///
/// [`IndexedInstruments`]: rustrade_instrument::index::IndexedInstruments
fn index_account_event<MarketKind>(
    indexer: &AccountEventIndexer,
    event: UnindexedAccountEvent,
) -> Result<EngineEvent<MarketKind>, SimFault> {
    let event = indexer.account_event(event).map_err(|error| {
        SimFault(format!(
            "venue produced an unindexable AccountEvent: {error}"
        ))
    })?;

    Ok(EngineEvent::Account(AccountStreamEvent::Item(event)))
}

/// Log a one-line summary of what each venue booked, for a run's post-mortem.
pub(crate) fn log_venue_summary(venues: &FnvIndexMap<ExchangeIndex, SimVenue>) {
    for (exchange, slot) in venues {
        info!(
            %exchange,
            exchange_id = %slot.venue.exchange,
            orders_booked = slot.venue.order_sequence(),
            "SimRunner venue finished"
        );
    }
}

#[cfg(test)]
// Test code: panicking on a bad fixture is acceptable, and an `expect` message names which
// invariant the fixture violated.
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::engine::execution_tx::{ExecutionTxMap, MultiExchangeTxMap};
    use futures::{StreamExt, stream};
    use jiff::{civil::Time, tz::TimeZone};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use rustrade_data::{
        event::{DataKind, MarketEvent},
        streams::consumer::MarketStreamEvent,
        subscription::{candle::Candle, trade::PublicTrade},
    };
    use rustrade_execution::{
        AccountSnapshot, CloseSeries, MarginEffect, PeriodicMarginInterest, SpotMarginConfig,
        StockBorrowFee, StockBorrowTerms,
        balance::{AssetBalance, Balance},
        client::mock::{MockExecutionConfig, VenueLatency},
        exchange::mock::VenueInstrumentMarket,
        fill::{BarShare, MarketOrderTiming, NextBarPrice, RestingLiquidity, StaleMarketPolicy},
        holding_cost::{AccrualDays, DailyAccrual, DayCount, RateSeries},
        impact::MarketImpactConfig,
        market::{MarketDepth, MarketSnapshot},
        order::{
            OrderKey, OrderKind, TimeInForce,
            id::{ClientOrderId, StrategyId},
            request::{
                OnCancelFailure, OrderRequestCancel, OrderRequestOpen, RequestCancel, RequestOpen,
            },
            state::{InactiveOrderState, OrderState},
        },
    };
    use rustrade_instrument::{
        Side,
        asset::name::AssetNameExchange,
        index::IndexedInstruments,
        instrument::{InstrumentIndex, name::InstrumentNameExchange},
        test_utils::instrument,
    };
    use rustrade_integration::channel::Tx;
    use std::sync::Arc;

    const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;

    fn at(millis: i64) -> Timestamp {
        Timestamp::from_millisecond(millis).unwrap()
    }

    /// The single fixture instrument's index.
    ///
    /// Asserted against the built index in [`Harness::new`], so a test can name the instrument
    /// while writing its source script — before the harness that indexes it exists.
    fn instrument_key() -> InstrumentIndex {
        InstrumentIndex::new(0)
    }

    fn funded(asset: &str, amount: Decimal) -> AssetBalance<AssetNameExchange> {
        AssetBalance {
            asset: AssetNameExchange::new(asset),
            balance: Balance::new(amount, amount),
            time_exchange: at(0),
        }
    }

    /// A venue with a round trip of `latency_ms`, split evenly between the legs.
    fn config(latency_ms: u64) -> MockExecutionConfig {
        MockExecutionConfig::new(
            EXCHANGE,
            AccountSnapshot {
                exchange: EXCHANGE,
                balances: vec![funded("btc", dec!(100)), funded("usdt", dec!(10_000_000))],
                instruments: vec![],
            },
            VenueLatency::round_trip(std::time::Duration::from_millis(latency_ms)),
        )
    }

    /// A market `Item` at `millis`, priced at `price`.
    fn market(millis: i64, price: Decimal) -> Timed<EngineEvent<DataKind>> {
        Timed::new(
            EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                time_exchange: at(millis),
                time_received: at(millis),
                exchange: EXCHANGE,
                instrument: instrument_key(),
                kind: DataKind::Trade(PublicTrade {
                    id: "t".into(),
                    price,
                    amount: dec!(0.01),
                    side: None,
                }),
            })),
            at(millis),
        )
    }

    /// A candle closing at `millis`, as every in-tree candle producer stamps one.
    fn candle(millis: i64, ohlc: [Decimal; 4]) -> Timed<EngineEvent<DataKind>> {
        candle_with_volume(millis, ohlc, dec!(1))
    }

    /// A candle closing at `millis` with `volume` traded in it.
    fn candle_with_volume(
        millis: i64,
        [open, high, low, close]: [Decimal; 4],
        volume: Decimal,
    ) -> Timed<EngineEvent<DataKind>> {
        Timed::new(
            EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                time_exchange: at(millis),
                time_received: at(millis),
                exchange: EXCHANGE,
                instrument: instrument_key(),
                kind: DataKind::Candle(
                    Candle::new(at(millis), open, high, low, close).with_volume(Some(volume)),
                ),
            })),
            at(millis),
        )
    }

    /// A candle closing at `millis` with `volume` traded in it and a bid/ask `spread` at its
    /// close.
    fn candle_with_spread(
        millis: i64,
        [open, high, low, close]: [Decimal; 4],
        volume: Decimal,
        spread: Decimal,
    ) -> Timed<EngineEvent<DataKind>> {
        Timed::new(
            EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                time_exchange: at(millis),
                time_received: at(millis),
                exchange: EXCHANGE,
                instrument: instrument_key(),
                kind: DataKind::Candle(
                    Candle::new(at(millis), open, high, low, close)
                        .with_volume(Some(volume))
                        .with_spread(Some(spread)),
                ),
            })),
            at(millis),
        )
    }

    /// `config` filling a taker at the side of the book it crosses.
    fn crossing(config: MockExecutionConfig) -> MockExecutionConfig {
        config.with_fill_model(rustrade_execution::fill::SimFillConfig::BidAsk(
            rustrade_execution::fill::BidAskFillModel,
        ))
    }

    /// The fixture's configuration, holding each market order for its instrument's next bar and
    /// filling it at that bar's open.
    fn next_bar_config(latency_ms: u64) -> MockExecutionConfig {
        config(latency_ms).with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open))
    }

    /// The fixture's configuration, holding a market order on a market not observed fresh within
    /// 5ms for its next fresh observation.
    fn stale_wait_config() -> MockExecutionConfig {
        config(0).with_stale_market(StaleMarketPolicy::Wait {
            max_age: std::time::Duration::from_millis(5),
        })
    }

    /// The state the last order snapshot in `events` reports.
    fn last_order_state(events: &[EngineEvent<DataKind>]) -> &OrderState {
        events
            .iter()
            .rev()
            .find_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderSnapshot(order),
                    ..
                })) => Some(&order.0.order.state),
                _ => None,
            })
            .expect("the run reported an order")
    }

    /// An auxiliary (class 0) source event at `millis`.
    fn expiry(millis: i64) -> Timed<EngineEvent<DataKind>> {
        Timed::new(EngineEvent::ContractExpiry(instrument_key()), at(millis))
    }

    /// A 2-for-1 split of the fixture instrument, effective at `millis`.
    fn split(millis: i64) -> Timed<EngineEvent<DataKind>> {
        Timed::new(
            EngineEvent::CorporateAction {
                id: "split".into(),
                instrument: instrument_key(),
                kind: rustrade_instrument::corporate_action::CorporateActionKind::StockSplit {
                    ratio: rustrade_instrument::corporate_action::SplitRatio::new(dec!(2)).unwrap(),
                },
                policy: crate::SplitRoundingPolicy::Fractional,
                effective_time: at(millis),
            },
            at(millis),
        )
    }

    /// A compact label for an emitted event, so a test asserts the *sequence* a run produces rather
    /// than restating each event's contents — which is what every ordering guarantee here is about.
    fn label(event: &EngineEvent<DataKind>) -> &'static str {
        match event {
            EngineEvent::Market(_) => "market",
            EngineEvent::ContractExpiry(_) => "aux",
            EngineEvent::CorporateAction { .. } => "source_split",
            EngineEvent::Shutdown(Shutdown::AfterDrain) => "after_drain",
            EngineEvent::Shutdown(Shutdown::Immediate) => "shutdown",
            EngineEvent::Account(AccountStreamEvent::Item(event)) => match &event.kind {
                AccountEventKind::Snapshot(_) => "snapshot",
                AccountEventKind::BalanceSnapshot(_) => "balance",
                AccountEventKind::Trade(_) => "trade",
                AccountEventKind::OrderSnapshot(_) => "order",
                AccountEventKind::OrderCancelled(_) => "cancelled",
                AccountEventKind::OrderDeadline(_) => "deadline",
                AccountEventKind::CorporateAction(_) => "split",
                _ => "account_other",
            },
            _ => "other",
        }
    }

    type TestSource = stream::Iter<std::vec::IntoIter<Timed<EngineEvent<DataKind>>>>;

    /// A `SimRunner` over one simulated spot venue, plus the pieces the `Engine` would own.
    ///
    /// Requests are queued through the real [`MultiExchangeTxMap`] and the clock is advanced by
    /// hand, so a test drives the runner exactly as `Engine::process` does: read an event, advance
    /// simulated time to it, send whatever it provoked, read the next.
    struct Harness {
        runner: SimRunner<TestSource, DataKind>,
        txs: MultiExchangeTxMap,
        clock: HistoricalClock,
        exchange: ExchangeIndex,
    }

    impl Harness {
        fn new(latency_ms: u64, source: Vec<Timed<EngineEvent<DataKind>>>) -> Self {
            Self::with_config(config(latency_ms), source)
        }

        fn with_config(
            config: MockExecutionConfig,
            source: Vec<Timed<EngineEvent<DataKind>>>,
        ) -> Self {
            Self::with_options(config, SimVenueOptions::default(), source)
        }

        fn with_options(
            config: MockExecutionConfig,
            options: SimVenueOptions,
            source: Vec<Timed<EngineEvent<DataKind>>>,
        ) -> Self {
            let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
            assert_eq!(
                instruments.instruments()[0].key,
                instrument_key(),
                "the fixture's source scripts name this index before the index exists"
            );

            let SimExecutionBuild {
                execution_tx_map,
                venues,
            } = SimExecutionBuilder::new(&instruments)
                .add_venue_with_options(config, options)
                .unwrap()
                .build();

            let exchange = *venues
                .keys()
                .next()
                .expect("one venue was added, so one is built");
            let clock = HistoricalClock::new(at(0));

            Self {
                runner: SimRunner::new(venues, stream::iter(source), clock.clone()),
                txs: execution_tx_map,
                clock,
                exchange,
            }
        }

        /// The same harness, abandoning a run after `limit` deliverables with no source event.
        fn with_feedback_limit(self, limit: usize) -> Self {
            Self {
                runner: self.runner.with_feedback_limit(limit),
                ..self
            }
        }

        /// Stand in for the `Engine`: queue a market buy on the venue's channel, stamped with the
        /// price the strategy saw. The `Engine`'s send path does this synchronously inside
        /// `process`, which is why the runner observes it on the very next poll.
        ///
        /// The stamp is decision-time provenance only. This runner drives a market-driven venue,
        /// which prices the fill from its own book — so `price` is what the strategy was looking
        /// at, not what it will pay.
        fn send_open(&self, price: Decimal) {
            self.send_market(price, TimeInForce::ImmediateOrCancel);
        }

        /// Queue a market buy working for `time_in_force`, sent having seen `price`.
        fn send_market(&self, price: Decimal, time_in_force: TimeInForce) {
            self.send(ExecutionRequest::Open(OrderRequestOpen {
                key: OrderKey {
                    exchange: self.exchange,
                    instrument: instrument_key(),
                    strategy: StrategyId::new("test"),
                    cid: ClientOrderId::random(),
                },
                state: RequestOpen::new(
                    Side::Buy,
                    // `None` by construction for a Market order; the venue prices it from `market`.
                    None,
                    dec!(0.01),
                    OrderKind::Market,
                    time_in_force,
                )
                .with_market(MarketSnapshot::new(None, None, Some(price))),
            }));
        }

        /// Queue a resting buy limit at `price`.
        ///
        /// It carries no `MarketSnapshot`: a limit order is judged and priced against the venue's
        /// own market, which this runner routes to it from the source.
        fn send_limit(&self, price: Decimal) -> ClientOrderId {
            let cid = ClientOrderId::random();
            self.send(ExecutionRequest::Open(OrderRequestOpen {
                key: OrderKey {
                    exchange: self.exchange,
                    instrument: instrument_key(),
                    strategy: StrategyId::new("test"),
                    cid: cid.clone(),
                },
                state: RequestOpen::new(
                    Side::Buy,
                    Some(price),
                    dec!(0.01),
                    OrderKind::Limit,
                    TimeInForce::GoodUntilCancelled { post_only: false },
                ),
            }));
            cid
        }

        /// A resting buy that retires itself at `expiry`, returning the id so it can be cancelled.
        fn send_limit_gtd(&self, price: Decimal, expiry: Timestamp) -> ClientOrderId {
            let cid = ClientOrderId::random();
            self.send(ExecutionRequest::Open(OrderRequestOpen {
                key: OrderKey {
                    exchange: self.exchange,
                    instrument: instrument_key(),
                    strategy: StrategyId::new("test"),
                    cid: cid.clone(),
                },
                state: RequestOpen::new(
                    Side::Buy,
                    Some(price),
                    dec!(0.01),
                    OrderKind::Limit,
                    TimeInForce::GoodTillDate { expiry },
                ),
            }));
            cid
        }

        /// A buy limit at `price` whose remainder is to be cancelled `cancel_after_ms` after it
        /// is sent.
        fn send_limit_cancelled_after(&self, price: Decimal, cancel_after_ms: u64) {
            self.send(ExecutionRequest::Open(OrderRequestOpen {
                key: OrderKey {
                    exchange: self.exchange,
                    instrument: instrument_key(),
                    strategy: StrategyId::new("test"),
                    cid: ClientOrderId::random(),
                },
                state: RequestOpen::new(
                    Side::Buy,
                    Some(price),
                    dec!(0.01),
                    OrderKind::Limit,
                    TimeInForce::GoodUntilCancelled { post_only: false },
                )
                .with_cancel_after(std::time::Duration::from_millis(cancel_after_ms)),
            }));
        }

        fn send_cancel(&self, cid: ClientOrderId) {
            self.send(ExecutionRequest::Cancel(OrderRequestCancel {
                key: OrderKey {
                    exchange: self.exchange,
                    instrument: instrument_key(),
                    strategy: StrategyId::new("test"),
                    cid,
                },
                state: RequestCancel { id: None },
            }));
        }

        fn send(&self, request: ExecutionRequest) {
            self.txs
                .find(&self.exchange)
                .expect("the fixture venue is routable")
                .send(request)
                .expect("the runner holds the receiver for the whole test");
        }

        /// Read the next event's label, as the engine's feed would read the event itself.
        async fn next(&mut self) -> Option<&'static str> {
            self.runner.next().await.as_ref().map(label)
        }

        /// The fixture venue's own view of the fixture instrument, if anything has routed it one.
        fn venue_market(&self) -> Option<VenueInstrumentMarket> {
            self.runner
                .venues()
                .get(&self.exchange)
                .expect("the fixture venue is registered")
                .venue
                .market(&InstrumentNameExchange::new("btc_usdt"))
                .copied()
        }

        /// Drain the rest of the run into labels.
        async fn rest(&mut self) -> Vec<&'static str> {
            self.rest_events()
                .await
                .iter()
                .map(label)
                .collect::<Vec<_>>()
        }

        /// Drain the rest of the run into whole events, for the assertions a label cannot make —
        /// the price a fill was struck at, or which error a cancel was answered with.
        async fn rest_events(&mut self) -> Vec<EngineEvent<DataKind>> {
            let mut events = Vec::new();
            while let Some(event) = self.runner.next().await {
                events.push(event);
            }
            events
        }
    }

    /// The price of every trade in a run, in delivery order.
    fn trade_prices(events: &[EngineEvent<DataKind>]) -> Vec<Decimal> {
        events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(trade),
                    ..
                })) => Some(trade.price),
                _ => None,
            })
            .collect()
    }

    /// Every cancel response in a run, as `Ok(())` or the error it was refused with.
    fn cancel_outcomes(events: &[EngineEvent<DataKind>]) -> Vec<Result<(), String>> {
        events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderCancelled(response),
                    ..
                })) => Some(
                    response
                        .state
                        .as_ref()
                        .map(|_| ())
                        .map_err(|error| error.to_string()),
                ),
                _ => None,
            })
            .collect()
    }

    /// A filler deliverable, for tests that care about a queue entry's key rather than its
    /// contents.
    fn filler() -> Payload {
        Payload::Deliver(Deliverable::Account(UnindexedAccountEvent {
            exchange: EXCHANGE,
            kind: AccountEventKind::Snapshot(AccountSnapshot {
                exchange: EXCHANGE,
                balances: vec![],
                instruments: vec![],
            }),
        }))
    }

    /// Equal times must not decide the order between themselves: a `BinaryHeap` is not a stable
    /// sort, so without `seq` two deliverables booked at one instant pop in an unspecified order —
    /// and the balance of a fill could follow the response that reports it.
    #[test]
    fn scheduled_events_pop_in_time_then_seq_order() {
        let mut heap = BinaryHeap::new();
        for (millis, seq) in [(20, 5), (10, 1), (10, 3), (10, 2), (5, 9)] {
            heap.push(Reverse(ScheduledEvent {
                time: at(millis),
                class: CLASS_ACCOUNT,
                seq,
                exchange: ExchangeIndex::new(0),
                payload: filler(),
            }));
        }

        let popped = std::iter::from_fn(|| heap.pop())
            .map(|Reverse(event)| (event.time.as_millisecond(), event.seq))
            .collect::<Vec<_>>();

        assert_eq!(popped, vec![(5, 9), (10, 1), (10, 2), (10, 3), (20, 5)]);
    }

    /// `class` orders the queue itself, not only the comparison against the source.
    ///
    /// Comparing it at the peek alone would let the queue hand back a low-priority entry while a
    /// high-priority one sat behind it at the same instant — an action booked after the fill it
    /// was supposed to precede. The pins that would catch it elsewhere cannot: the result-stability
    /// fixture sends one order kind, so a class inversion leaves its artifact byte-identical.
    #[test]
    fn scheduled_events_pop_in_class_order_before_seq_order() {
        let mut heap = BinaryHeap::new();
        // Pushed with `seq` ascending *against* class, so an `Ord` that ignored class would pop
        // them in exactly the reverse of the expected order rather than coincidentally agreeing.
        for (class, seq) in [
            (CLASS_MARKET, 0),
            (CLASS_DEADLINE, 1),
            (CLASS_ACCOUNT, 2),
            (CLASS_AUX, 3),
            (CLASS_ACTION, 4),
        ] {
            heap.push(Reverse(ScheduledEvent {
                time: at(10),
                class,
                seq,
                exchange: ExchangeIndex::new(0),
                payload: filler(),
            }));
        }

        let popped = std::iter::from_fn(|| heap.pop())
            .map(|Reverse(event)| event.class)
            .collect::<Vec<_>>();

        assert_eq!(
            popped,
            vec![
                CLASS_ACTION,
                CLASS_AUX,
                CLASS_ACCOUNT,
                CLASS_DEADLINE,
                CLASS_MARKET
            ],
            "at one instant the venue acts first, an order deadline follows the account events, \
             and market data is marked last"
        );
    }

    /// The venue's opening account state must reach the `Engine` before any market data.
    ///
    /// Besides seeding balances and instruments it is what marks the venue's account connection
    /// healthy — `ConnectivityStates::update_from_account_event` flips on *any* account event — and
    /// an `Engine` that never sees one waits on it forever.
    /// A request the venue's index cannot translate would otherwise be dropped unanswered, so it
    /// stops the run, naming the key.
    #[tokio::test]
    #[should_panic(expected = "SimRunner received open request for non-configured key")]
    async fn a_request_for_a_key_the_venue_does_not_index_panics_naming_it() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100))]);
        assert_eq!(harness.next().await, Some("snapshot"));

        harness.send(ExecutionRequest::Open(OrderRequestOpen {
            key: OrderKey {
                exchange: harness.exchange,
                instrument: InstrumentIndex::new(7),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new("unindexed"),
            },
            state: RequestOpen::new(
                Side::Buy,
                None,
                dec!(0.01),
                OrderKind::Market,
                TimeInForce::ImmediateOrCancel,
            ),
        }));

        harness.next().await;
    }

    #[test]
    fn debug_shows_the_queue_without_requiring_debug_of_the_source() {
        let harness = Harness::new(0, vec![market(10, dec!(100))]);

        let debug = format!("{:?}", harness.runner);

        assert!(debug.contains("SimRunner"), "{debug}");
        assert!(debug.contains("SimCore"), "{debug}");
        assert!(debug.contains("pending"), "{debug}");
    }

    #[tokio::test]
    async fn venue_snapshots_are_emitted_before_any_source_event() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
    }

    /// The ordering this type exists for: a fill stamped at `T` reaches the `Engine` before the
    /// market event at `T`.
    ///
    /// Otherwise the market event marks a position the `Engine` does not yet hold, and the terminal
    /// `pnl_unrealised` describes a position the run never had. This is #289 in one assertion.
    #[tokio::test]
    async fn an_account_event_precedes_the_market_event_at_the_same_instant() {
        // Two events share instant 10: the one that provokes the order, and the one the fill must
        // overtake.
        let mut harness = Harness::new(0, vec![market(10, dec!(100)), market(10, dec!(100))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // What the Engine does while processing that market event.
        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
            "the whole fill precedes the second event at instant 10"
        );
    }

    /// Auxiliary events keep the tie, matching the merge this runner reads from: a corporate action
    /// or expiry adjusts a position before any fill stamped at that instant is applied to it.
    #[tokio::test]
    async fn an_aux_event_precedes_an_account_event_at_the_same_instant() {
        let mut harness = Harness::new(
            0,
            vec![market(10, dec!(100)), expiry(10), market(30, dec!(100))],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                "aux",
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
            "the aux event at instant 10 leads the fill scheduled at instant 10"
        );
    }

    /// A split in the source reaches the venue, which cancels the order resting on the instrument.
    /// The `Engine` is shown the venue's own split a `from_venue` leg later, and then the cancel.
    #[tokio::test]
    async fn a_split_reaches_the_engine_from_the_venue_ahead_of_its_cancels() {
        let mut harness = Harness::new(
            100,
            vec![market(0, dec!(100)), split(200), market(400, dec!(50))],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(0));
        let cid = harness.send_limit(dec!(90));

        let events = harness.rest_events().await;

        let labels = events.iter().map(label).collect::<Vec<_>>();
        assert_eq!(
            labels,
            [
                "balance",
                "order",
                "split",
                "balance",
                "order",
                "balance",
                "market",
                "after_drain"
            ],
            "the open rests, then the split, then its cancel, then the holding restated"
        );
        let EngineEvent::Account(AccountStreamEvent::Item(cancel)) = &events[4] else {
            unreachable!("labelled an order above");
        };
        let AccountEventKind::OrderSnapshot(report) = &cancel.kind else {
            unreachable!("labelled an order above");
        };
        assert_eq!(report.0.order.key.cid, cid);
        let OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) = &report.0.order.state
        else {
            panic!("the split cancels the order: {:?}", report.0.order.state);
        };
        assert_eq!(cancelled.time_exchange, at(200), "stamped at the split");
        assert_eq!(cancel.exchange, harness.exchange);
        assert_eq!(
            harness.venue_market().unwrap().split_at,
            None,
            "the market after the split ended the wait"
        );
    }

    /// A source that gives a split later than it took effect: the fill the venue made in between,
    /// still on its way, reaches the `Engine` ahead of the split all the same.
    #[tokio::test]
    async fn a_split_given_late_reaches_the_engine_after_the_fills_before_it() {
        let late = Timed::new(split(120).value, at(160));
        let mut harness = Harness::new(
            100,
            vec![
                market(0, dec!(100)),
                market(150, dec!(80)),
                late,
                market(400, dec!(40)),
            ],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(0));
        harness.send_limit(dec!(90));

        let labels = harness.rest().await;

        let place = |wanted| labels.iter().position(|label| *label == wanted);
        let (fill, split) = (place("trade").unwrap(), place("split").unwrap());
        assert!(fill < split, "{labels:?}");
    }

    /// The venue trades nothing on the instrument between the split and its next market event.
    #[tokio::test]
    async fn after_a_split_the_venue_waits_for_the_instrument_s_next_market_event() {
        // Something after the split, so the run is not yet at its end when the split is shown.
        let later =
            EngineEvent::TradingStateUpdate(crate::engine::state::trading::TradingState::Enabled);
        let source = vec![market(0, dec!(100)), split(10), Timed::new(later, at(20))];
        let mut harness = Harness::new(0, source);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        assert_eq!(harness.next().await, Some("split"));

        assert_eq!(harness.venue_market().unwrap().split_at, Some(at(10)));
        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert!(
            matches!(
                last_order_state(&events),
                OrderState::Inactive(InactiveOrderState::OpenFailed(_))
            ),
            "a market order is refused as unpriced: {events:#?}"
        );
    }

    /// An L1 book at `millis`, quoting `bid` / `ask`.
    ///
    /// `millis` must be after 0: the fold keeps only a book newer than the one it holds, and the
    /// empty book it starts with is stamped at the epoch, which is `at(0)`.
    fn l1(millis: i64, bid: Decimal, ask: Decimal) -> Timed<EngineEvent<DataKind>> {
        assert!(millis > 0, "a book at the epoch is not folded");
        Timed::new(
            EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                time_exchange: at(millis),
                time_received: at(millis),
                exchange: EXCHANGE,
                instrument: instrument_key(),
                kind: DataKind::OrderBookL1(rustrade_data::subscription::book::OrderBookL1 {
                    last_update_time: at(millis),
                    best_bid: Some(rustrade_data::books::Level::new(bid, dec!(1))),
                    best_ask: Some(rustrade_data::books::Level::new(ask, dec!(1))),
                }),
            })),
            at(millis),
        )
    }

    /// The book folded before a split is restated: beside a trade after the split the venue shows
    /// its sides at half their prices and twice their sizes.
    #[tokio::test]
    async fn the_market_folded_before_a_split_is_restated() {
        let mut harness = Harness::new(
            0,
            vec![l1(5, dec!(99), dec!(101)), split(10), market(20, dec!(50))],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        assert_eq!(
            harness.venue_market().unwrap().snapshot.best_bid,
            Some(dec!(99)),
            "the pre-split book is folded"
        );

        let _ = harness.rest_events().await;

        let market = harness.venue_market().unwrap();
        assert_eq!(market.snapshot.best_bid, Some(dec!(49.5)));
        assert_eq!(market.snapshot.best_ask, Some(dec!(50.5)));
        assert_eq!(market.depth, MarketDepth::new(Some(dec!(2)), Some(dec!(2))));
    }

    /// A split the venue does not apply keeps the folded market: here, the same split again, which
    /// the venue has already applied.
    #[tokio::test]
    async fn a_split_the_venue_does_not_apply_keeps_the_folded_market() {
        let mut harness = Harness::new(
            0,
            vec![
                l1(5, dec!(99), dec!(101)),
                split(10),
                l1(20, dec!(49), dec!(51)),
                split(30),
                market(40, dec!(50)),
            ],
        );

        let _ = harness.rest_events().await;

        let market = harness.venue_market().unwrap();
        assert_eq!(market.snapshot.last_price, Some(dec!(50)));
        assert_eq!(
            market.snapshot.best_bid,
            Some(dec!(49)),
            "the post-split book is kept"
        );
        assert_eq!(market.split_at, None, "the repeated split marked nothing");
    }

    /// The venue holds 100 BTC and no market, so it cannot price the half share a 1-for-8 split
    /// leaves. The `Engine` could apply it, and would go on with a share count the venue does not
    /// have.
    #[tokio::test]
    async fn a_split_only_the_venue_refuses_ends_the_run_before_the_engine_sees_it() {
        let mut reverse = split(10);
        let EngineEvent::CorporateAction { kind, policy, .. } = &mut reverse.value else {
            unreachable!("`split` builds a corporate action");
        };
        *kind = CorporateActionKind::StockSplit {
            ratio: rustrade_instrument::corporate_action::SplitRatio::new(dec!(0.125)).unwrap(),
        };
        *policy = SplitRoundingPolicy::Floor;
        let mut harness = Harness::new(0, vec![reverse, market(20, dec!(800))]);

        assert_eq!(harness.rest().await, vec!["snapshot"]);
        assert!(harness.runner.is_terminated());
        assert_eq!(
            harness.runner.error(),
            Some(&RustradeError::CorporateActionRefused {
                exchange: EXCHANGE,
                instrument: harness.runner.venues()[0]
                    .indexer
                    .map
                    .find_own_instrument_name_exchange(instrument_key())
                    .unwrap()
                    .clone(),
                id: "split".into(),
                time: at(10),
                refusal: CorporateActionRefusal::NoPriceForCashInLieu,
            })
        );
    }

    #[test]
    fn only_a_refusal_the_engine_shares_lets_a_run_go_on() {
        use CorporateActionRefusal::*;
        for shared in [
            InstrumentKindNotSupported,
            KindNotSupported,
            AmbiguousSplitTarget,
        ] {
            assert!(engine_refuses_too(shared), "{shared:?}");
        }
        for venue_alone in [
            SplitNotApplied,
            SplitNotLast,
            SplitPaidOutFraction,
            TradedSinceSplit,
            UnknownInstrument,
            HeldByAnotherInstrument,
            FractionalShortUnderFloor,
            NoPriceForCashInLieu,
            Overflow,
            OptionExposureAtNonStandardSplit,
            OptionCollateralShortfall,
        ] {
            assert!(!engine_refuses_too(venue_alone), "{venue_alone:?}");
        }
    }

    /// Simulated latency moves a fill to a later instant, and the source is read up to it.
    ///
    /// The same script run at zero latency delivers the fill before the intervening market event;
    /// at 200ms it delivers after. Nothing sleeps either way — the offsets are applied to the queue
    /// key, so the two runs take the same wall-clock time.
    #[tokio::test]
    async fn simulated_latency_shifts_delivery_past_an_intervening_market_event() {
        async fn run(latency_ms: u64) -> Vec<&'static str> {
            let mut harness = Harness::new(
                latency_ms,
                vec![
                    market(0, dec!(100)),
                    market(100, dec!(100)),
                    market(300, dec!(100)),
                ],
            );

            assert_eq!(harness.next().await, Some("snapshot"));
            assert_eq!(harness.next().await, Some("market"));

            harness.clock.advance_to(at(0));
            harness.send_open(dec!(100));

            harness.rest().await
        }

        assert_eq!(
            run(0).await,
            vec![
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "market",
                "after_drain"
            ],
            "at zero latency the fill is visible at the instant it was requested"
        );

        // 200ms is split into two 100ms legs, so the round trip lands at instant 200 — past the
        // event at 100, before the one at 300.
        assert_eq!(
            run(200).await,
            vec![
                "market",
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
            "a 200ms round trip delivers the fill between the events at 100 and 300"
        );
    }

    /// Exhausting the source asks the `Engine` to stop generating, and only then drains.
    ///
    /// Emitting `Shutdown::AfterDrain` first is what bounds the drain: the `Engine` suppresses
    /// further algo orders on that event, so nothing new is booked while the queue empties. A fill
    /// booked against the final source event is still delivered in full, which is the guarantee
    /// that stops a run ending with its ledgers disagreeing.
    #[tokio::test]
    async fn source_exhaustion_asks_the_engine_to_stop_before_the_queue_is_drained() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // Booked against the very last source event.
        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec!["after_drain", "balance", "balance", "trade", "order"],
            "the Engine is told to stop first, then everything owed is delivered"
        );
    }

    /// The termination latch reports only what `poll_next` has actually done, so a `select!` over
    /// this stream cannot drop the last event by believing it ended early.
    #[tokio::test]
    async fn is_terminated_latches_only_once_a_poll_has_returned_none() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100))]);

        assert!(!harness.runner.is_terminated());
        assert_eq!(harness.next().await, Some("snapshot"));
        assert!(!harness.runner.is_terminated());

        assert_eq!(harness.rest().await, vec!["market", "after_drain"]);
        assert!(harness.runner.is_terminated());
    }

    /// A graceful drain has nothing to ask of this runner: it already owes the `Engine` everything
    /// scheduled and ends only once it has delivered it.
    #[tokio::test]
    async fn drain_is_a_no_op() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        harness.send(ExecutionRequest::Drain);

        assert_eq!(
            harness.rest().await,
            vec!["market", "after_drain"],
            "the run continues unchanged"
        );
    }

    /// `Shutdown` abandons whatever is still scheduled, matching its documented meaning — the
    /// abrupt counterpart to the drain above.
    #[tokio::test]
    async fn shutdown_abandons_whatever_is_still_scheduled() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100))]);

        assert_eq!(harness.next().await, Some("snapshot"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));
        harness.send(ExecutionRequest::Shutdown);

        assert_eq!(
            harness.rest().await,
            Vec::<&str>::new(),
            "the order is abandoned before its venue ever sees it, and no source event follows"
        );
        assert!(harness.runner.is_terminated());
    }

    /// A strategy trading on its own fills at zero latency is reported rather than spun on.
    ///
    /// Each delivered account event provokes another order whose outcome is stamped at the same
    /// instant, so it outranks every later source event: simulated time stops and the queue grows
    /// without bound. The limit is lowered here to make the runaway four events long, one spot
    /// fill, instead of ten thousand. The test
    /// `a_strategy_trading_on_its_own_fills_is_reported_rather_than_hung` covers the same
    /// condition end to end at the real default.
    #[tokio::test]
    async fn the_feedback_limit_reports_a_zero_delay_cycle_rather_than_emitting_forever() {
        let mut harness = Harness::new(0, vec![market(10, dec!(100)), market(20, dec!(100))]);
        harness.runner = harness.runner.with_feedback_limit(4);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // Two fills' worth of deliverables, all stamped at instant 10, all ahead of the event at 20.
        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec!["balance", "balance", "trade", "order"],
            "exactly `limit` account events are emitted with no source event between them"
        );

        assert!(harness.runner.is_terminated());
        assert_eq!(
            harness.runner.error(),
            Some(&RustradeError::SimFeedbackLoop {
                exchange: EXCHANGE,
                time: at(10),
                limit: 4,
            }),
            "the report names the venue and the instant simulated time stopped at"
        );
        assert!(
            harness.runner.core.pending.is_empty(),
            "the second fill, still owed when the run was abandoned, is discarded with it"
        );
    }

    /// The budget counts account events between source events, not account events at one instant.
    /// With a non-zero latency, simulated time does advance from fill to fill, yet the run is still
    /// abandoned when more than `limit` account events fall before the next source event: the case
    /// of a strategy answering its own fills with more orders than it was filled on, or trading on
    /// its own fills through a long gap in the data.
    #[tokio::test]
    async fn the_feedback_limit_also_stops_a_cycle_whose_time_advances() {
        // 100 ms is two legs of 50: the opens sent at 10 act at 60 and their fills land at 110.
        let mut harness = Harness::new(100, vec![market(10, dec!(100)), market(1_000, dec!(100))])
            .with_feedback_limit(4);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec!["balance", "balance", "trade", "order"],
            "exactly `limit` account events are emitted before the source event at 1000"
        );
        assert_eq!(
            harness.runner.error(),
            Some(&RustradeError::SimFeedbackLoop {
                exchange: EXCHANGE,
                time: at(110),
                limit: 4,
            }),
            "the run stops at 110, one round trip after the requests at 10, not at their instant"
        );
    }

    /// A source event resets the budget, so a strategy that trades steadily is not mistaken for a
    /// runaway however long the run is.
    #[tokio::test]
    async fn a_source_event_resets_the_feedback_budget() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(100)),
                market(20, dec!(100)),
                market(30, dec!(100)),
            ],
        );
        harness.runner = harness.runner.with_feedback_limit(4);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // Four deliverables at instant 10 — exactly the budget, and no more.
        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("trade"));
        assert_eq!(harness.next().await, Some("order"));

        // The next source event proves time is advancing, so the next fill starts from zero again.
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(20));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
            "a second full fill is delivered, so the budget was reset rather than accumulated"
        );
        assert_eq!(harness.runner.error(), None);
    }

    /// A margin interest model on a venue that takes no loans would charge nothing, silently, so
    /// the builder refuses it.
    #[test]
    fn a_venue_charging_margin_interest_without_spot_margin_is_refused() {
        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        let options = SimVenueOptions::default().with_margin_interest(Arc::new(
            PeriodicMarginInterest::new(SignedDuration::from_hours(1), DayCount::Act365),
        ));

        let refused = SimExecutionBuilder::new(&instruments)
            .add_venue_with_options(config(0), options.clone());
        assert!(
            matches!(&refused, Err(RustradeError::ExecutionBuilder(reason)) if reason.contains("no spot_margin")),
            "{refused:?}"
        );

        let margin = config(0).with_spot_margin(
            SpotMarginConfig::new(
                AssetNameExchange::new("usdt"),
                dec!(3),
                MarginEffect::Borrow,
            )
            .unwrap(),
        );
        assert!(
            SimExecutionBuilder::new(&instruments)
                .add_venue_with_options(margin, options)
                .is_ok()
        );
    }

    /// A stock borrow fee on a venue that lends no shares is refused, as margin interest is.
    #[test]
    fn a_venue_charging_a_stock_borrow_fee_without_spot_margin_is_refused() {
        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        let fee = StockBorrowFee::new(DailyAccrual::new(
            Time::constant(20, 0, 0, 0),
            TimeZone::UTC,
            AccrualDays::Calendar,
            DayCount::Act360,
        ));
        let options = SimVenueOptions::default().with_stock_borrow(Arc::new(fee.clone()));

        let refused = SimExecutionBuilder::new(&instruments)
            .add_venue_with_options(config(0), options.clone());
        assert!(
            matches!(&refused, Err(RustradeError::ExecutionBuilder(reason)) if reason.contains("needs spot_margin")),
            "{refused:?}"
        );

        let margin = config(0).with_spot_margin(
            SpotMarginConfig::new(
                AssetNameExchange::new("usdt"),
                dec!(3),
                MarginEffect::Borrow,
            )
            .unwrap(),
        );
        assert!(
            SimExecutionBuilder::new(&instruments)
                .add_venue_with_options(margin.clone(), options)
                .is_ok()
        );

        // What the venue refuses of the fee itself reaches the caller.
        let closes = CloseSeries::new(vec![(Timestamp::MIN, dec!(1))]).unwrap();
        let terms = StockBorrowTerms::new(RateSeries::constant(dec!(0)), closes).unwrap();
        let unlisted = fee.with_stock(InstrumentNameExchange::new("unlisted"), terms);
        let refused = SimExecutionBuilder::new(&instruments).add_venue_with_options(
            margin,
            SimVenueOptions::default().with_stock_borrow(Arc::new(unlisted)),
        );
        assert!(
            matches!(&refused, Err(RustradeError::ExecutionBuilder(reason)) if reason.contains("unlisted")),
            "{refused:?}"
        );
    }

    /// A configuration the venue refuses is the builder's error, not a panic.
    #[test]
    fn a_venue_configuration_spelling_one_asset_two_ways_is_refused() {
        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        let mut respelled = config(0);
        respelled.initial_state.balances[0].asset = AssetNameExchange::new("BTC");

        let refused = SimExecutionBuilder::new(&instruments).add_venue(respelled);

        assert!(
            matches!(
                &refused,
                Err(RustradeError::ExecutionBuilder(reason))
                    if reason.contains("cannot be built: the configuration spells one asset two ways")
            ),
            "{refused:?}"
        );
    }

    /// A session calendar handed in through the options is the venue's: without it a day limit
    /// order is refused, and with it the order rests.
    #[test]
    fn a_session_calendar_in_the_options_lets_the_venue_take_a_day_limit() {
        use jiff::civil;
        use rustrade_instrument::{calendar::DailySession, zone};

        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        let day_limit = || OrderRequestOpen {
            key: OrderKey {
                exchange: EXCHANGE,
                instrument: rustrade_instrument::instrument::name::InstrumentNameExchange::new(
                    "btc_usdt",
                ),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new("day"),
            },
            state: RequestOpen::new(
                Side::Buy,
                Some(dec!(100)),
                dec!(1),
                OrderKind::Limit,
                TimeInForce::GoodUntilEndOfDay,
            ),
        };

        let mut plain = builder::market_driven_venue(
            &config(0),
            SimVenueOptions::default(),
            &instruments,
            None,
        )
        .unwrap();
        assert!(
            matches!(
                plain.open_order(day_limit()).response.state,
                OrderState::Inactive(InactiveOrderState::OpenFailed(_))
            ),
            "no calendar, no day limit"
        );

        let close = DailySession::new(
            civil::time(9, 30, 0, 0),
            civil::time(16, 0, 0, 0),
            zone::new_york().clone(),
        )
        .unwrap();
        let options = SimVenueOptions::default().with_session_calendar(
            Arc::new(close),
            rustrade_execution::client::mock::ClosedSessionPolicy::Off,
        );
        let mut venue =
            builder::market_driven_venue(&config(0), options, &instruments, None).unwrap();
        let rested = venue.open_order(day_limit());
        assert!(
            matches!(rested.response.state, OrderState::Active(_)),
            "{:?}",
            rested.response.state
        );
    }

    /// A calendar in the options replaces the configured close entirely: a seeded day order is
    /// placed by it, not first by the configured close (which it would then keep). Without one,
    /// the configured close places it.
    #[test]
    fn a_session_calendar_in_the_options_places_seeded_day_orders_over_the_configured_close() {
        use jiff::{SignedDuration, Timestamp, civil, tz::TimeZone};
        use rustrade_execution::{
            InstrumentAccountSnapshot,
            client::mock::{SessionCalendarConfig, SessionConfig},
            order::{
                Order,
                id::{OrderId, VenueOrderId},
                state::Open,
            },
            position::PositionReport,
        };
        use rustrade_instrument::{
            calendar::DailySession, instrument::name::InstrumentNameExchange, zone,
        };

        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        // Accepted Monday 2026-11-09 at 15:00 UTC.
        let accepted: Timestamp = "2026-11-09T15:00:00Z".parse().unwrap();
        let mut config = config(0);
        // 16:00 New York would place it at Monday 21:00 UTC.
        config.sessions = Some(SessionConfig::new(SessionCalendarConfig::Daily(
            DailySession::new(
                civil::time(9, 30, 0, 0),
                civil::time(16, 0, 0, 0),
                zone::new_york().clone(),
            )
            .unwrap(),
        )));
        config.initial_state.instruments = vec![InstrumentAccountSnapshot {
            instrument: InstrumentNameExchange::new("btc_usdt"),
            orders: vec![OrderReport::state_only(Order {
                key: OrderKey {
                    exchange: EXCHANGE,
                    instrument: InstrumentNameExchange::new("btc_usdt"),
                    strategy: StrategyId::new("test"),
                    cid: ClientOrderId::new("seeded"),
                },
                side: Side::Buy,
                price: Some(dec!(100)),
                quantity: dec!(1),
                kind: OrderKind::Limit,
                time_in_force: TimeInForce::GoodUntilEndOfDay,
                state: OrderState::active(Open::new(
                    VenueOrderId::Assigned(OrderId::new("seeded")),
                    accepted,
                    Decimal::ZERO,
                )),
            })],
            orders_complete: true,
            position: PositionReport::Unreported,
            isolated: None,
        }];

        // With no calendar in the options, the configured close places it.
        let configured =
            builder::market_driven_venue(&config, SimVenueOptions::default(), &instruments, None)
                .unwrap();
        assert_eq!(
            configured.next_deadline(),
            Some(
                "2026-11-09T21:00:00Z".parse::<Timestamp>().unwrap()
                    + SignedDuration::from_nanos(1)
            )
        );

        // 12:00 UTC places it at Tuesday noon, the first close after 15:00 Monday.
        let noon = DailySession::new(
            civil::time(0, 0, 0, 0),
            civil::time(12, 0, 0, 0),
            TimeZone::UTC,
        )
        .unwrap();
        let options = SimVenueOptions::default().with_session_calendar(
            Arc::new(noon),
            rustrade_execution::client::mock::ClosedSessionPolicy::Off,
        );
        let venue = builder::market_driven_venue(&config, options, &instruments, None).unwrap();

        assert_eq!(
            venue.next_deadline(),
            Some(
                "2026-11-10T12:00:00Z".parse::<Timestamp>().unwrap()
                    + SignedDuration::from_nanos(1)
            )
        );
    }

    /// A configured opening balance stamped before the session start must not arrive behind the
    /// clock.
    ///
    /// `time_engine_start` is derived from the dataset at run time, so a static configuration
    /// cannot be written to agree with it. Before the seeding snapshot was stamped at the session
    /// start, every such run logged `HistoricalClock received out-of-order events` at ERROR — once
    /// per venue, per run — for a configuration that was never wrong.
    #[tokio::test]
    async fn seeded_balances_are_stamped_at_the_session_start() {
        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        let SimExecutionBuild { venues, .. } = SimExecutionBuilder::new(&instruments)
            .add_venue(config(0))
            .unwrap()
            .build();

        // `config`'s balances are stamped `at(0)`; open the session long after that, which is the
        // ordinary case — opening balances are captured before the data the run replays.
        let session_start = at(60_000);
        let clock = HistoricalClock::new(session_start);
        let source: Vec<Timed<EngineEvent<DataKind>>> = Vec::new();
        let mut runner = SimRunner::new(venues, stream::iter(source), clock.clone());

        let event = runner
            .next()
            .await
            .expect("the seeding snapshot is queued ahead of every source event");

        let EngineEvent::Account(AccountStreamEvent::Item(event)) = event else {
            panic!("the first event a venue produces is its seeding account snapshot");
        };
        let AccountEventKind::Snapshot(snapshot) = event.kind else {
            panic!("the seeding account event is a snapshot");
        };

        assert_eq!(
            snapshot.balances.len(),
            2,
            "the fixture funds two assets, so two balances must be seeded"
        );
        for balance in &snapshot.balances {
            assert_eq!(
                balance.time_exchange, session_start,
                "a seeded balance is the account's opening condition, so it is stamped at the \
                 instant the session opens - not at whatever the configuration recorded"
            );
        }

        assert_eq!(
            snapshot.time_most_recent(),
            Some(session_start),
            "the snapshot the clock reads must be the session start, not an earlier instant"
        );
        assert_eq!(
            clock.time(),
            session_start,
            "the clock must be left where it started: a seeding snapshot is an opening condition, \
             not an observation that moves the simulated instant"
        );
    }

    /// The venue is fed each market event, and is fed it **before** the `Engine` is.
    ///
    /// The routing is behaviour-neutral today — nothing in the venue reads its market to price a
    /// fill — which is exactly why it needs pinning. A route that silently stopped working would
    /// change no result and fail no other test, right up until resting orders started matching
    /// against a market that was never delivered.
    #[tokio::test]
    async fn a_market_event_reaches_the_venues_before_the_engine_sees_it() {
        let mut harness = Harness::new(0, vec![market(1_000, dec!(50_000))]);

        assert!(
            harness.venue_market().is_none(),
            "a venue has no market until one is routed to it"
        );

        assert_eq!(
            harness.next().await,
            Some("snapshot"),
            "the seeding snapshot leads"
        );
        assert!(
            harness.venue_market().is_none(),
            "an account event carries no price, so it must not touch the venue's market"
        );

        assert_eq!(harness.next().await, Some("market"));

        let market = harness
            .venue_market()
            .expect("the venue must hold the market event just emitted");
        assert_eq!(
            market.time_exchange,
            at(1_000),
            "the venue's market is stamped with the event's own instant"
        );
        assert_eq!(
            market.snapshot.last_price,
            Some(dec!(50_000)),
            "a trade at 50,000 is the instrument's price"
        );
    }

    /// Later events replace earlier ones, so the venue tracks the market rather than its first
    /// sight of it.
    #[tokio::test]
    async fn the_venues_market_advances_with_the_source() {
        let mut harness = Harness::new(
            0,
            vec![market(1_000, dec!(50_000)), market(2_000, dec!(50_500))],
        );
        let _ = harness.rest().await;

        let market = harness.venue_market().expect("both events were routed");
        assert_eq!(market.time_exchange, at(2_000));
        assert_eq!(market.snapshot.last_price, Some(dec!(50_500)));
    }

    /// A fill caused by a market event is delivered *after* that event, because it cannot precede
    /// its own cause — and immediately after it, so the position it opens is marked to that tick.
    ///
    /// This is the one place the ordering contract's "account events lead market data" reads as an
    /// exception. It is not: the contract is about *marking*, and a fill delivered immediately
    /// after the tick that caused it is booked at that instant and marked at that instant.
    #[tokio::test]
    async fn a_resting_fill_follows_the_tick_that_caused_it() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(20, dec!(90)),
                market(30, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // 200 traded, so a bid at 100 is not marketable and rests.
        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                // The reservation, then the response saying the order is working.
                "balance",
                "order",
                // The tick that crosses it...
                "market",
                // ...and only then the fill it caused, trade before terminal order.
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
            "the fill follows its cause, and its trade precedes the order it terminated"
        );
    }

    /// Within the instant that caused it, a resting fill still leads the remaining market events —
    /// so a position opened at `T` is marked to `T` rather than left unmarked until the next
    /// instant, which is the ordering #289 exists to prevent.
    ///
    /// This fails if the class of a scheduled deliverable is ever changed from account (1) to
    /// something ranking below market data.
    #[tokio::test]
    async fn a_resting_fill_precedes_the_remaining_market_events_at_its_instant() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(20, dec!(90)),
                market(20, dec!(91)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "order", //
                "market",
                "balance",
                "balance",
                "trade",
                "order", //
                "market",
                "after_drain"
            ],
            "the fill leads the second market event at instant 20, which marks it to that instant"
        );
    }

    /// An auxiliary event at the fill's instant still leads it, exactly as it leads a fill provoked
    /// by a request: a corporate action or expiry adjusts a position before any fill stamped at
    /// that instant is applied to it.
    #[tokio::test]
    async fn an_aux_event_at_a_resting_fills_instant_still_leads() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                expiry(20),
                market(20, dec!(90)),
                market(30, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "order", //
                "aux",
                "market",
                "balance",
                "balance",
                "trade",
                "order", //
                "market",
                "after_drain"
            ],
            "the aux event at instant 20 leads the tick that caused the fill, and so the fill"
        );
    }

    /// A tick-caused fill pays `from_venue` alone. Nothing was requested, so there is no
    /// `to_venue` leg to pay — charging both would model a round trip that never happened.
    #[tokio::test]
    async fn a_resting_fill_pays_one_latency_leg_not_two() {
        // 200ms round trip, so each leg is 100ms.
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(500, dec!(90)),
                market(550, dec!(200)),
                market(700, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                // The open pays both legs: requested at 10, visible at 210.
                "balance",
                "order", //
                // The tick at 500 crosses it; the fill is visible at 600, so it lands after the
                // event at 550 and before the one at 700. Two legs would have put it at 700.
                "market",
                "market",
                "balance",
                "balance",
                "trade",
                "order", //
                "market",
                "after_drain"
            ],
            "the fill is visible one `from_venue` leg after the tick that caused it"
        );
    }

    /// A deadline is reached at its own instant, between ticks, rather than at whichever tick or
    /// request next moves the venue's clock.
    ///
    /// The order rests below the market and is never crossed, so nothing but its deadline can
    /// retire it, and no tick falls on the deadline.
    #[tokio::test]
    async fn a_deadline_is_reached_at_its_own_instant_between_ticks() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(500, dec!(200)),
                market(700, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        // Far below the market, so only the deadline at 300 can retire it.
        harness.send_limit_gtd(dec!(1), at(300));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "balance",
                "order", // the open rests
                "balance",
                "order", // retired at 300: release, then the terminal snapshot
                "market",
                "market",
                "after_drain"
            ],
            "the expiry precedes the tick at 500, which no longer has to reach it"
        );
        let EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
            kind: AccountEventKind::OrderSnapshot(Snapshot(expired)),
            ..
        })) = &events[3]
        else {
            panic!(
                "the fourth event is the expired order, got: {:?}",
                events[3]
            );
        };
        assert_eq!(expired.order.state.time_exchange(), Some(at(300)));
    }

    /// A deadline that falls on a tick's instant is reached before the tick, as any venue-bound
    /// action at an instant precedes the market at it.
    #[tokio::test]
    async fn a_deadline_on_a_ticks_instant_is_reached_before_the_tick() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(500, dec!(200)),
                market(700, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit_gtd(dec!(1), at(500));

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "order", // the open rests
                "balance",
                "order", // retired at 500
                "market",
                "market",
                "after_drain"
            ],
        );
    }

    /// An order cancelled before its deadline leaves a wake-up behind in the queue, which does
    /// nothing when it pops.
    #[tokio::test]
    async fn a_wake_up_superseded_by_a_cancel_does_nothing() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(100, dec!(200)),
                market(700, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let cid = harness.send_limit_gtd(dec!(1), at(500));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(100));
        harness.send_cancel(cid);

        assert_eq!(
            harness.rest().await,
            vec!["balance", "cancelled", "market", "after_drain"],
            "the cancel releases the hold, and nothing expires at 500"
        );
    }

    /// Re-placing an order with a far deadline, again and again, does not grow the queue: a
    /// wake-up is queued only for a deadline earlier than the one already queued.
    #[tokio::test]
    async fn re_placing_an_expiring_order_does_not_grow_the_queue() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(900_000, dec!(200))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(10));

        for _ in 0..200 {
            let cid = harness.send_limit_gtd(dec!(1), at(500_000));
            assert_eq!(harness.next().await, Some("balance"));
            assert_eq!(harness.next().await, Some("order"));
            harness.send_cancel(cid);
            assert_eq!(harness.next().await, Some("balance"));
            assert_eq!(harness.next().await, Some("cancelled"));
        }

        assert!(
            harness.runner.core.pending.len() <= 1,
            "one wake-up at most, not one per order: {}",
            harness.runner.core.pending.len()
        );
    }

    /// A venue woken at its own deadline moves simulated time forward, so what it produces does
    /// not count towards the feedback budget: a quiet stretch of the source with many
    /// deadlines in it is not a feedback cycle.
    #[tokio::test]
    async fn deadlines_between_source_events_do_not_spend_the_feedback_budget() {
        // The five opens alone deliver ten events after the tick at 10; the five expiries would
        // take that to twenty with no source event between them.
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(1_000, dec!(200))])
            .with_feedback_limit(12);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(10));
        for deadline in [100, 200, 300, 400, 500] {
            harness.send_limit_gtd(dec!(1), at(deadline));
        }

        let labels = harness.rest().await;
        assert_eq!(harness.runner.error(), None);
        assert_eq!(labels.len(), 22, "{labels:?}");
        assert_eq!(labels[20..], ["market", "after_drain"]);
    }

    /// Simulated time ends with the last source event: a deadline after it is never reached, as
    /// before deadlines were woken for.
    #[tokio::test]
    async fn a_deadline_after_the_last_source_event_is_not_reached() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(100, dec!(200))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit_gtd(dec!(1), at(500));

        assert_eq!(
            harness.rest().await,
            vec!["balance", "order", "market", "after_drain"],
        );
    }

    /// The legs of a [`CancelThenOpen`] group, all for the fixture instrument: cancels of
    /// `cancels`, then a resting buy limit at 1 under each of `opens`.
    fn cancel_then_open(
        exchange: ExchangeIndex,
        cancels: &[&ClientOrderId],
        opens: &[&ClientOrderId],
    ) -> ExecutionRequest {
        let key = |cid: &ClientOrderId| OrderKey {
            exchange,
            instrument: instrument_key(),
            strategy: StrategyId::new("test"),
            cid: cid.clone(),
        };
        ExecutionRequest::CancelThenOpen(CancelThenOpen::new(
            cancels
                .iter()
                .map(|cid| OrderRequestCancel {
                    key: key(cid),
                    state: RequestCancel { id: None },
                })
                .collect(),
            opens
                .iter()
                .map(|cid| OrderRequestOpen {
                    key: key(cid),
                    state: RequestOpen::new(
                        Side::Buy,
                        Some(dec!(1)),
                        dec!(0.01),
                        OrderKind::Limit,
                        TimeInForce::GoodUntilCancelled { post_only: false },
                    ),
                })
                .collect(),
        ))
    }

    /// A group's cancel acts one trip after it is sent, and its opens one round trip after that, in
    /// the group's order: the cancel's answer back to the sender, and the opens out to the venue.
    ///
    /// Each leg is 100 ms. Sent at 210, the cancel acts at 310 and is answered at 410; the open
    /// then acts at 510 and is answered at 610, between the ticks at 605 and 705. An open acting
    /// with its cancel would be answered at 410, before the tick at 505.
    #[tokio::test]
    async fn a_groups_open_acts_one_round_trip_after_its_cancel() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(405, dec!(200)),
                market(505, dec!(200)),
                market(605, dec!(200)),
                market(705, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        harness.clock.advance_to(at(210));
        let replacements: Vec<_> = (0..3).map(|_| ClientOrderId::random()).collect();
        harness.send(cancel_then_open(
            harness.exchange,
            &[&resting],
            &replacements.iter().collect::<Vec<_>>(),
        ));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "market",    // 405
                "balance",   // 410: the cancel releases the resting order's hold
                "cancelled", // 410
                "market",    // 505
                "market",    // 605
                "balance",   // 610: each open, acted at 510
                "order",     // 610
                "balance",   // 610
                "order",     // 610
                "balance",   // 610
                "order",     // 610
                "market",    // 705
                "after_drain"
            ]
        );
        assert_eq!(cancel_outcomes(&events), vec![Ok(())]);
        let opened: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderSnapshot(Snapshot(order)),
                    ..
                })) => Some((
                    order.order.key.cid.clone(),
                    matches!(order.order.state, OrderState::Active(_)),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            opened,
            replacements
                .into_iter()
                .map(|cid| (cid, true))
                .collect::<Vec<_>>(),
            "each open rests, acted on in the group's order"
        );
    }

    /// A group whose cancel fails never reaches the venue with its opens. Each is answered dropped,
    /// in the group's order, with the cancel's answer, one round trip after the group was sent.
    #[tokio::test]
    async fn a_groups_failed_cancel_drops_its_opens_unsent() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(205, dec!(200)),
                market(215, dec!(200)),
                market(505, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let unknown = ClientOrderId::random();
        let (first, second, third) = (
            ClientOrderId::random(),
            ClientOrderId::random(),
            ClientOrderId::random(),
        );
        harness.send(cancel_then_open(
            harness.exchange,
            &[&unknown],
            &[&first, &second, &third],
        ));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "market",    // 205
                "cancelled", // 210: no such order
                "order",     // 210: first, dropped
                "order",     // 210: second, dropped
                "order",     // 210: third, dropped
                "market",    // 215
                "market",    // 505: nothing more from the venue
                "after_drain"
            ]
        );
        assert!(cancel_outcomes(&events)[0].is_err(), "{events:?}");
        let dropped = OrderState::inactive(rustrade_execution::error::OrderError::NotPlaced(
            rustrade_execution::error::NotPlacedReason::CancelFailed { cancel: unknown },
        ));
        let orders: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderSnapshot(Snapshot(order)),
                    ..
                })) => Some((order.order.key.cid.clone(), order.order.state.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(
            orders,
            vec![
                (first, dropped.clone()),
                (second, dropped.clone()),
                (third, dropped)
            ],
            "in the group's order"
        );
        let venue = &harness.runner.venues()[&harness.exchange].venue;
        assert!(
            venue.orders_open(&[]).unwrap().is_empty(),
            "the venue never saw the opens"
        );
    }

    /// `SendOpens` sends a group's opens after a failed cancel, one round trip after the cancel
    /// acted, as after a cancel that succeeded.
    #[tokio::test]
    async fn send_opens_sends_a_groups_opens_after_a_failed_cancel() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(205, dec!(200)),
                market(305, dec!(200)),
                market(405, dec!(200)),
                market(415, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let (unknown, open) = (ClientOrderId::random(), ClientOrderId::random());
        let ExecutionRequest::CancelThenOpen(group) =
            cancel_then_open(harness.exchange, &[&unknown], &[&open])
        else {
            unreachable!("the helper builds a group");
        };
        harness.send(ExecutionRequest::CancelThenOpen(
            group.with_on_cancel_failure(OnCancelFailure::SendOpens),
        ));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "market",    // 205
                "cancelled", // 210: no such order
                "market",    // 305
                "market",    // 405
                "balance",   // 410: the open, acted at 310
                "order",     // 410
                "market",    // 415
                "after_drain"
            ]
        );
        assert!(cancel_outcomes(&events)[0].is_err(), "{events:?}");
        assert!(
            matches!(last_order_state(&events), OrderState::Active(_)),
            "{:?}",
            last_order_state(&events)
        );
    }

    /// Each cancel's answer in `events`: the order's client order id, and the time the order was
    /// cancelled at, or the error.
    fn cancel_answers(
        events: &[EngineEvent<DataKind>],
    ) -> Vec<(ClientOrderId, Result<Timestamp, String>)> {
        events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderCancelled(response),
                    ..
                })) => Some((
                    response.key.cid.clone(),
                    response
                        .state
                        .as_ref()
                        .map(|cancelled| cancelled.time_exchange)
                        .map_err(|error| error.to_string()),
                )),
                _ => None,
            })
            .collect()
    }

    /// The client order id of each order the fixture venue holds open.
    fn venue_open_cids(harness: &Harness) -> Vec<ClientOrderId> {
        harness.runner.venues()[&harness.exchange]
            .venue
            .orders_open(&[])
            .unwrap()
            .into_iter()
            .map(|order| order.key.cid)
            .collect()
    }

    /// A cancel of an open held behind its group's cancel is answered at once, at the instant it
    /// was sent, as the `ExecutionManager` answers it, and the venue never sees the open. The
    /// group's other open is sent once its cancel is answered, as before.
    ///
    /// Each leg is 100 ms. The group and the cancel are sent at 210; the group's cancel acts at
    /// 310 and is answered at 410; the other open acts at 510 and is answered at 610.
    #[tokio::test]
    async fn a_cancel_of_a_held_open_is_answered_at_once_and_never_sent() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(405, dec!(200)),
                market(505, dec!(200)),
                market(605, dec!(200)),
                market(705, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        harness.clock.advance_to(at(210));
        let (s2, other) = (ClientOrderId::random(), ClientOrderId::random());
        harness.send(cancel_then_open(
            harness.exchange,
            &[&resting],
            &[&s2, &other],
        ));
        harness.send_cancel(s2.clone());

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "cancelled", // 210: s2, never sent
                "market",    // 405
                "balance",   // 410: the group's cancel releases the resting order's hold
                "cancelled", // 410
                "market",    // 505
                "market",    // 605
                "balance",   // 610: the other open, acted at 510
                "order",     // 610
                "market",    // 705
                "after_drain"
            ]
        );
        assert_eq!(
            cancel_answers(&events),
            vec![(s2, Ok(at(210))), (resting, Ok(at(310)))]
        );
        assert_eq!(
            venue_open_cids(&harness),
            vec![other],
            "the venue never saw s2"
        );
    }

    /// A stop moved as `[cancel resting] -> [open s2]`, then replaced by an exit as
    /// `[cancel s2] -> [open exit]` before the first cancel is answered: s2 is answered at once,
    /// and the exit goes out only once the resting order's cancel is answered, as s2 would have.
    #[tokio::test]
    async fn a_group_cancelling_a_held_open_waits_for_the_cancel_it_waited_for() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(405, dec!(200)),
                market(505, dec!(200)),
                market(605, dec!(200)),
                market(705, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        harness.clock.advance_to(at(210));
        let (s2, exit) = (ClientOrderId::random(), ClientOrderId::random());
        harness.send(cancel_then_open(harness.exchange, &[&resting], &[&s2]));
        harness.send(cancel_then_open(harness.exchange, &[&s2], &[&exit]));

        assert_eq!(
            harness.next().await,
            Some("cancelled"),
            "210: s2, never sent"
        );
        let actions = harness
            .runner
            .core
            .pending
            .iter()
            .filter(|Reverse(event)| matches!(event.payload, Payload::Act(_)))
            .count();
        assert_eq!(
            actions, 1,
            "only the first group's cancel goes to the venue: the second group sends nothing"
        );

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "market",    // 405
                "balance",   // 410
                "cancelled", // 410: the resting order
                "market",    // 505
                "market",    // 605
                "balance",   // 610: the exit, acted at 510
                "order",     // 610
                "market",    // 705
                "after_drain"
            ]
        );
        assert_eq!(cancel_answers(&events), vec![(resting, Ok(at(310)))]);
        assert_eq!(venue_open_cids(&harness), vec![exit]);
    }

    /// A group that withdraws a held open and also sends a cancel of its own waits for both: its
    /// own cancel failing drops the exit even though the inherited one succeeded, and the drop
    /// follows both answers.
    #[tokio::test]
    async fn a_group_waits_for_its_own_cancel_and_the_inherited_one() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(405, dec!(200)),
                market(505, dec!(200)),
                market(605, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        harness.clock.advance_to(at(210));
        let (s2, unknown, exit) = (
            ClientOrderId::random(),
            ClientOrderId::random(),
            ClientOrderId::random(),
        );
        harness.send(cancel_then_open(harness.exchange, &[&resting], &[&s2]));
        harness.send(cancel_then_open(
            harness.exchange,
            &[&s2, &unknown],
            &[&exit],
        ));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "cancelled", // 210: s2, never sent
                "market",    // 405
                "balance",   // 410: the resting order's cancel
                "cancelled", // 410
                "cancelled", // 410: no such order
                "order",     // 410: the exit, dropped after both answers
                "market",    // 505
                "market",    // 605: nothing more from the venue
                "after_drain"
            ]
        );
        let answers = cancel_answers(&events);
        assert_eq!(answers[0], (s2, Ok(at(210))));
        assert_eq!(answers[1], (resting, Ok(at(310))));
        assert_eq!(answers[2].0, unknown);
        assert!(answers[2].1.is_err(), "{answers:?}");
        assert_eq!(
            *last_order_state(&events),
            OrderState::inactive(rustrade_execution::error::OrderError::NotPlaced(
                rustrade_execution::error::NotPlacedReason::CancelFailed { cancel: unknown },
            )),
        );
        assert!(venue_open_cids(&harness).is_empty());
    }

    /// A group with no cancels waits on nothing, so its opens go at once, as the
    /// `ExecutionManager` sends them, not a round trip later. The `Engine` never sends one.
    #[tokio::test]
    async fn a_group_without_cancels_sends_its_opens_at_once() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(205, dec!(200)),
                market(215, dec!(200)),
                market(305, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let open = ClientOrderId::random();
        harness.send(cancel_then_open(harness.exchange, &[], &[&open]));

        assert_eq!(
            harness.rest().await,
            vec![
                "market",  // 205
                "balance", // 210: acted at 110
                "order",   // 210
                "market",  // 215
                "market",  // 305
                "after_drain"
            ]
        );
        assert_eq!(venue_open_cids(&harness), vec![open]);
    }

    /// When the cancel the held open waited for fails, the exit is dropped under its own group's
    /// policy, naming that cancel, with that cancel's answer.
    #[tokio::test]
    async fn an_inherited_cancels_failure_drops_the_later_groups_opens() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(205, dec!(200)),
                market(215, dec!(200)),
                market(505, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let (unknown, s2, exit) = (
            ClientOrderId::random(),
            ClientOrderId::random(),
            ClientOrderId::random(),
        );
        harness.send(cancel_then_open(harness.exchange, &[&unknown], &[&s2]));
        harness.send(cancel_then_open(harness.exchange, &[&s2], &[&exit]));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "cancelled", // 10: s2, never sent
                "market",    // 205
                "cancelled", // 210: no such order
                "order",     // 210: the exit, dropped
                "market",    // 215
                "market",    // 505: nothing more from the venue
                "after_drain"
            ]
        );
        let answers = cancel_answers(&events);
        assert_eq!(answers[0], (s2, Ok(at(10))));
        assert!(answers[1].1.is_err(), "{answers:?}");
        assert_eq!(
            *last_order_state(&events),
            OrderState::inactive(rustrade_execution::error::OrderError::NotPlaced(
                rustrade_execution::error::NotPlacedReason::CancelFailed { cancel: unknown },
            )),
        );
        assert!(venue_open_cids(&harness).is_empty());
    }

    /// The open is held until its group's cancel is answered, and no longer: a cancel the `Engine`
    /// sends on reading that answer finds it released, and reaches the venue behind it.
    #[tokio::test]
    async fn a_cancel_sent_on_the_groups_answer_reaches_the_venue() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(405, dec!(200)),
                market(415, dec!(200)),
                market(705, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        harness.clock.advance_to(at(210));
        let s2 = ClientOrderId::random();
        harness.send(cancel_then_open(harness.exchange, &[&resting], &[&s2]));
        assert_eq!(harness.next().await, Some("market")); // 405
        assert_eq!(harness.next().await, Some("balance")); // 410
        assert_eq!(harness.next().await, Some("cancelled")); // 410: the resting order

        harness.clock.advance_to(at(410));
        harness.send_cancel(s2.clone());

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "market",    // 415
                "balance",   // 610: s2, acted at 510
                "order",     // 610
                "balance",   // 610: its cancel, acted at 510 behind it
                "cancelled", // 610
                "market",    // 705
                "after_drain"
            ]
        );
        assert_eq!(cancel_answers(&events), vec![(s2, Ok(at(510)))]);
        assert!(venue_open_cids(&harness).is_empty());
    }

    /// With several cancels, a dropped open names the first that failed, even after one that
    /// succeeded.
    #[tokio::test]
    async fn a_dropped_open_names_the_groups_first_failed_cancel() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(20, dec!(200))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        let (first_unknown, second_unknown, open) = (
            ClientOrderId::random(),
            ClientOrderId::random(),
            ClientOrderId::random(),
        );
        harness.send(cancel_then_open(
            harness.exchange,
            &[&resting, &first_unknown, &second_unknown],
            &[&open],
        ));

        let events = harness.rest_events().await;
        let outcomes: Vec<_> = cancel_outcomes(&events).iter().map(Result::is_ok).collect();
        assert_eq!(outcomes, vec![true, false, false]);
        assert_eq!(
            last_order_state(&events),
            &OrderState::inactive(rustrade_execution::error::OrderError::NotPlaced(
                rustrade_execution::error::NotPlacedReason::CancelFailed {
                    cancel: first_unknown,
                },
            ))
        );
    }

    /// An amend of the resting buy under `cid`, moving its price to `price`.
    fn amend_to(exchange: ExchangeIndex, cid: ClientOrderId, price: Decimal) -> ExecutionRequest {
        use rustrade_execution::order::{
            amend::{AmendPatch, AmendTarget, RequestAmend},
            id::VenueOrderId,
            request::OrderRequestAmend,
        };
        ExecutionRequest::Amend(OrderRequestAmend {
            key: OrderKey {
                exchange,
                instrument: instrument_key(),
                strategy: StrategyId::new("test"),
                cid,
            },
            state: RequestAmend::new(
                VenueOrderId::ClientAssigned,
                AmendPatch::default().with_price(price),
                AmendTarget {
                    side: Side::Buy,
                    price: Some(dec!(1)),
                    quantity: dec!(0.01),
                    kind: OrderKind::Limit,
                    time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
                    reduce_only: None,
                },
                Decimal::ZERO,
            ),
        })
    }

    /// Every amend response in a run: the price it set, or the error it was refused with.
    fn amend_outcomes(events: &[EngineEvent<DataKind>]) -> Vec<Result<Option<Decimal>, String>> {
        events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderAmended(response),
                    ..
                })) => Some(
                    response
                        .state
                        .as_ref()
                        .map(|amended| amended.price)
                        .map_err(|error| error.to_string()),
                ),
                _ => None,
            })
            .collect()
    }

    /// An amend reaches the venue, which moves the order, then restates its hold and reports the
    /// order as it now rests before answering.
    #[tokio::test]
    async fn an_amend_moves_a_resting_order_and_restates_its_hold_first() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(100, dec!(200)),
                market(700, dec!(200)),
            ],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(10));
        let cid = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(100));
        harness.send(amend_to(harness.exchange, cid, dec!(2)));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec!["balance", "order", "account_other", "market", "after_drain"]
        );
        assert_eq!(amend_outcomes(&events), vec![Ok(Some(dec!(2)))]);
    }

    /// An amend the venue's config does not allow is refused without reaching the venue, as the
    /// `ExecutionManager` refuses one a live client does not declare.
    #[tokio::test]
    async fn an_amend_the_venue_does_not_declare_is_refused_unsent() {
        let mut harness = Harness::with_config(
            config(0).with_amend(rustrade_execution::client::mock::AmendConfig::NONE),
            vec![
                market(10, dec!(200)),
                market(100, dec!(200)),
                market(700, dec!(200)),
            ],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        harness.clock.advance_to(at(10));
        let cid = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(100));
        harness.send(amend_to(harness.exchange, cid, dec!(2)));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec!["account_other", "market", "after_drain"],
            "refused with nothing restated"
        );
        assert_eq!(
            amend_outcomes(&events),
            vec![Err("amend refused: the price cannot be amended".to_owned())]
        );
    }

    /// A deadline that passed before a cancel arrives is delivered ahead of the cancel's response,
    /// and the cancel is told the order expired.
    ///
    /// Nothing ticks between the open and the cancel; the venue is woken for the deadline itself.
    #[tokio::test]
    async fn a_deadline_reached_by_a_request_is_delivered_and_the_cancel_is_told_why() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(900, dec!(200))]);

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let cid = harness.send_limit_gtd(dec!(1), at(500));

        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        // Past the deadline, with no tick in between.
        harness.clock.advance_to(at(600));
        harness.send_cancel(cid);

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "order",     // retired at its deadline, before the cancel arrives
                "cancelled", // the cancel itself, answered `OrderAlreadyExpired`
                "market",
                "after_drain"
            ],
            "the sweep precedes the response to the request that provoked it"
        );
    }

    /// A tick between a request being sent and reaching its venue cannot fill it: the order was
    /// not on the book yet.
    ///
    /// The market dips through the limit at instant 50 and recovers by 100, while the order does
    /// not arrive until 110. Booking on the poll that observed the request instead would put the
    /// order on a book as of instant 10 and let the dip trade against it — a fill against
    /// liquidity that was gone before the order existed, and the strongest form of the look-ahead
    /// this runner exists to remove.
    #[tokio::test]
    async fn a_tick_before_an_order_arrives_cannot_fill_it() {
        // 200ms round trip, so each leg is 100ms.
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(50, dec!(90)),
                market(100, dec!(200)),
                market(900, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        let events = harness.rest_events().await;

        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                // Both ticks precede the order's arrival at 110, so neither can see it.
                "market",
                "market",
                // It arrives to the recovered market and rests, visible at 210.
                "balance",
                "order",
                "market",
                "after_drain"
            ],
            "the order rests on the book it arrives to, having missed the dip entirely"
        );
        assert!(
            trade_prices(&events).is_empty(),
            "an order that was still in flight when the market dipped has traded nothing"
        );
    }

    /// An order that *is* marketable on arrival takes the book it arrives to, at that book's price.
    ///
    /// The mirror of the test above: the dip at instant 50 does not recover, so the order reaches
    /// the venue marketable and crosses as the aggressor. The price is what distinguishes the two
    /// bookings — an order resting first and being matched later fills at its own limit, because a
    /// maker is paid the price it posted, while an aggressor pays the book.
    #[tokio::test]
    async fn an_order_marketable_on_arrival_takes_the_book_it_arrives_to() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(50, dec!(90)),
                market(900, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        let events = harness.rest_events().await;

        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "market", //
                "balance",
                "balance",
                "trade",
                "order", //
                "market",
                "after_drain"
            ],
            "the order fills on arrival rather than resting"
        );
        assert_eq!(
            trade_prices(&events),
            vec![dec!(90)],
            "an aggressor pays the market it arrived to, not the limit it would have rested at"
        );
    }

    /// A tick stamped at the very instant an order arrives does not get to price it.
    ///
    /// The tie has to be broken somewhere and this runner breaks it towards the venue: of the
    /// things stamped `T`, a venue acts on what it was handed before it is shown anything else.
    /// That is what an earlier design did structurally by booking every request before the source
    /// was peeked, and keeping it is what makes booking at the arrival instant leave every
    /// existing result untouched at a `to_venue` of zero, where the two instants coincide on every
    /// request.
    #[tokio::test]
    async fn a_tick_at_the_arrival_instant_does_not_price_the_order() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                // Stamped at exactly `10 + to_venue`.
                market(110, dec!(90)),
                market(900, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        let events = harness.rest_events().await;

        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                // The tick at 110, emitted after the venue has already booked the order against
                // the market as of instant 10 — the booking is not an emission, so it leaves no
                // label of its own.
                "market",
                // The order rested, visible one `from_venue` leg later at 210.
                "balance",
                "order", //
                // And the tick that followed it onto the book crossed it, also visible at 210.
                "balance",
                "balance",
                "trade",
                "order", //
                "market",
                "after_drain"
            ],
            "the order rests first and is crossed second, rather than arriving marketable"
        );
        assert_eq!(
            trade_prices(&events),
            vec![dec!(100)],
            "it rested first, so it was filled at its own limit rather than at the tick's price"
        );
    }

    /// A cancel loses to a fill that happened while it was in flight, and is told so.
    ///
    /// The race `to_venue` exists to model. The order is crossed at instant 340 by a tick the
    /// `Engine` has not seen the consequences of, while the cancel it sent at 300 does not reach
    /// the venue until 400. Booking the cancel on the poll that observed it would let it win every
    /// such race no matter how large the latency, which is the opposite of what modelling latency
    /// is for.
    #[tokio::test]
    async fn a_cancel_loses_to_a_fill_struck_while_it_was_in_flight() {
        let mut harness = Harness::new(
            200,
            vec![
                market(10, dec!(200)),
                market(300, dec!(200)),
                market(340, dec!(90)),
                market(900, dec!(200)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let cid = harness.send_limit(dec!(100));

        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));
        assert_eq!(harness.next().await, Some("market"));

        // Sent at 300, so it reaches the venue at 400 — after the tick at 340.
        harness.clock.advance_to(at(300));
        harness.send_cancel(cid);

        let events = harness.rest_events().await;

        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                // The tick at 340 crosses the resting order; the fill is visible at 440.
                "market",
                "balance",
                "balance",
                "trade",
                "order",
                // The cancel reaches the venue at 400 and is answered at 500.
                "cancelled",
                "market",
                "after_drain"
            ],
            "the fill is delivered whole, and the cancel is answered after it"
        );
        assert_eq!(
            trade_prices(&events),
            vec![dec!(100)],
            "the resting order filled at its own limit before the cancel could reach the venue"
        );
        assert_eq!(
            cancel_outcomes(&events),
            vec![Err("order rejected: order already fully filled".to_string())],
            "the cancel is told to reconcile against the fill rather than being granted"
        );
    }

    /// Latency is price-relevant: the same script at two latencies fills a market order at two
    /// prices, differing by exactly the ticks that printed while the order was in flight.
    ///
    /// This is the property modelling `to_venue` is *for*. While a market order was priced from
    /// the snapshot its own request carried, latency changed only when a result was delivered
    /// and never what it was — so a backtest could raise it to any value and report identical
    /// fills, which is a silent way of saying latency does not matter.
    #[tokio::test]
    async fn market_order_fill_price_moves_by_the_ticks_a_request_flies_over() {
        async fn fill_price_at(latency_ms: u64) -> Decimal {
            let mut harness = Harness::new(
                latency_ms,
                vec![
                    market(0, dec!(100)),
                    // Inside the flight interval at 200ms (a 100ms leg), outside it at zero.
                    market(50, dec!(110)),
                    // Outside it at both: a venue pricing from here would be reading a tick the
                    // order cannot have reached, which is the look-ahead this design forbids.
                    market(150, dec!(999)),
                    market(400, dec!(100)),
                ],
            );

            assert_eq!(harness.next().await, Some("snapshot"));
            assert_eq!(harness.next().await, Some("market"));

            harness.clock.advance_to(at(0));
            // Deliberately not a price the venue holds at any instant: a fill here would mean the
            // request's own snapshot had priced it.
            harness.send_open(dec!(1));

            let events = harness.rest_events().await;
            let prices = trade_prices(&events);
            assert_eq!(prices.len(), 1, "the script sends exactly one market order");
            prices[0]
        }

        assert_eq!(
            fill_price_at(0).await,
            dec!(100),
            "with no flight time the order is priced at the market it was decided against"
        );
        assert_eq!(
            fill_price_at(200).await,
            dec!(110),
            "a 100ms outbound leg carries the order over the tick at 50, and it pays that market"
        );
    }

    /// A latency leg longer than the simulated clock's whole range is a returned error, naming
    /// the leg, whether or not a `SignedDuration` could hold it. A leg of exactly that range is
    /// accepted.
    #[test]
    fn add_venue_refuses_a_latency_leg_longer_than_the_simulated_clock() {
        let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
        let range =
            std::time::Duration::try_from(Timestamp::MAX.duration_since(Timestamp::MIN)).unwrap();
        let past_range = range + std::time::Duration::from_nanos(1);
        assert!(
            SignedDuration::try_from(past_range).is_ok(),
            "the case past the clock's range must not be refused only as a SignedDuration"
        );

        for latency in [
            VenueLatency::new(range, std::time::Duration::ZERO),
            VenueLatency::new(std::time::Duration::ZERO, range),
        ] {
            let mut config = config(0);
            config.latency = latency;
            assert!(
                SimExecutionBuilder::new(&instruments)
                    .add_venue(config)
                    .is_ok(),
                "a leg of the clock's whole range is accepted: {latency:?}"
            );
        }

        for (latency, leg) in [
            (
                VenueLatency::new(std::time::Duration::MAX, std::time::Duration::ZERO),
                "to_venue",
            ),
            (
                VenueLatency::new(std::time::Duration::ZERO, std::time::Duration::MAX),
                "from_venue",
            ),
            (
                VenueLatency::new(past_range, std::time::Duration::ZERO),
                "to_venue",
            ),
            (
                VenueLatency::new(std::time::Duration::ZERO, past_range),
                "from_venue",
            ),
        ] {
            let mut config = config(0);
            config.latency = latency;
            let Err(RustradeError::ExecutionBuilder(message)) =
                SimExecutionBuilder::new(&instruments).add_venue(config)
            else {
                panic!("a leg longer than the clock's range is refused: {latency:?}");
            };
            assert!(message.contains(leg), "{message}");
        }
    }

    /// The two legs are applied separately: the order is priced at the market when `to_venue` ends,
    /// and its fill reaches the `Engine` `from_venue` after that. Swapping the legs, or applying
    /// one twice, prices it or delivers it at another instant.
    #[tokio::test]
    async fn each_latency_leg_is_applied_on_its_own_side_of_the_venue() {
        let mut config = config(0);
        config.latency = VenueLatency::new(
            std::time::Duration::from_millis(160),
            std::time::Duration::from_millis(40),
        );
        let mut harness = Harness::with_config(
            config,
            vec![
                market(0, dec!(100)),
                market(50, dec!(110)),
                // The last tick before the order arrives at 160.
                market(150, dec!(120)),
                // The fill is booked at 160 and reaches the `Engine` at 200, between these two.
                market(190, dec!(100)),
                market(210, dec!(100)),
                market(400, dec!(100)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(0));
        harness.send_open(dec!(1));

        let events = harness.rest_events().await;
        assert_eq!(
            trade_prices(&events),
            vec![dec!(120)],
            "priced at the market the order reached after its 160ms way to the venue"
        );
        let labels = events.iter().map(label).collect::<Vec<_>>();
        let trade = labels
            .iter()
            .position(|label| *label == "trade")
            .expect("the order fills");
        assert_eq!(
            labels[..trade]
                .iter()
                .filter(|label| **label == "market")
                .count(),
            3,
            "the fill arrives after the ticks at 50, 150 and 190 and before the one at 210: \
             {labels:?}"
        );
    }

    // ---------------------------------------------------------------------------------------
    // Market orders held for their instrument's next bar.
    // ---------------------------------------------------------------------------------------

    /// The fill a bar releases reaches the `Engine` before the bar does, so the strategy sees the
    /// bar with its order already filled, and the position the fill opened is marked to that bar.
    #[tokio::test]
    async fn a_bar_that_fills_a_held_market_order_is_shown_after_the_fill() {
        let mut harness = Harness::with_config(
            next_bar_config(0),
            vec![
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                candle(20, [dec!(102), dec!(110), dec!(98), dec!(108)]),
                candle(30, [dec!(108), dec!(112), dec!(106), dec!(111)]),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                // The hold, then the response saying the order is working.
                "balance",
                "order",
                // The fill the bar at 20 released, before that bar...
                "balance",
                "balance",
                "trade",
                "order",
                // ...which follows it.
                "market",
                "market",
                "after_drain"
            ],
        );
        assert_eq!(
            trade_prices(&events),
            vec![dec!(102)],
            "filled at the open of the bar after the one it was sent on"
        );
    }

    /// With a delay back from the venue, the fill is shown when it arrives: after its bar, as any
    /// fill delayed past an event is.
    #[tokio::test]
    async fn a_delayed_fill_of_a_held_market_order_follows_its_bar() {
        let mut harness = Harness::with_config(
            next_bar_config(10),
            vec![
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                candle(20, [dec!(102), dec!(110), dec!(98), dec!(108)]),
                candle(30, [dec!(108), dec!(112), dec!(106), dec!(111)]),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                // Booked at 15, answered at 20, ahead of the bar at 20 by class.
                "balance",
                "order",
                "market",
                // Released by the bar at 20, delivered at 25.
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
        );
    }

    // ---------------------------------------------------------------------------------------
    // Market orders on a stale market.
    // ---------------------------------------------------------------------------------------

    /// A market order sent after a bar that carried the price forward with nothing traded waits
    /// for the next bar something traded in, and is filled at its close after that bar is shown,
    /// as a resting order that bar crossed would be.
    #[tokio::test]
    async fn a_market_order_on_a_stale_market_fills_after_the_next_fresh_bar() {
        let mut harness = Harness::with_config(
            stale_wait_config(),
            vec![
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                candle_with_volume(20, [dec!(100); 4], Decimal::ZERO),
                candle(30, [dec!(102), dec!(110), dec!(98), dec!(108)]),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(20));
        harness.send_market(
            dec!(100),
            TimeInForce::GoodUntilCancelled { post_only: false },
        );

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                // The hold, then the response saying the order is working.
                "balance",
                "order",
                // The fresh bar at 30, the last the source has...
                "market",
                "after_drain",
                // ...then the fill it released, which follows it as a resting fill would.
                "balance",
                "balance",
                "trade",
                "order",
            ],
        );
        assert_eq!(
            trade_prices(&events),
            vec![dec!(108)],
            "filled at the fresh bar's close, not at the stale 100"
        );
    }

    /// An immediate-or-cancel market order on a stale market is refused at once rather than
    /// waiting.
    #[tokio::test]
    async fn an_immediate_market_order_on_a_stale_market_is_rejected() {
        let mut harness = Harness::with_config(
            stale_wait_config(),
            vec![
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                candle_with_volume(20, [dec!(100); 4], Decimal::ZERO),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(20));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            // Sent after the source's last event, so answered once it has ended.
            vec!["after_drain", "order"],
        );
        assert!(
            matches!(
                last_order_state(&events),
                OrderState::Inactive(InactiveOrderState::OpenFailed(_))
            ),
            "{:?}",
            last_order_state(&events)
        );
    }

    // ---------------------------------------------------------------------------------------
    // A bid/ask spread carried on bars.
    // ---------------------------------------------------------------------------------------

    /// A market buy on a bar that gives its spread crosses half of it: the bar's close plus half
    /// the spread, with no quote sent beside the bar.
    #[tokio::test]
    async fn a_taker_on_a_bar_with_a_spread_crosses_half_of_it() {
        let mut harness = Harness::with_config(
            crossing(config(0)),
            vec![candle_with_spread(
                10,
                [dec!(95), dec!(105), dec!(90), dec!(100)],
                dec!(1),
                dec!(2),
            )],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            trade_prices(&events),
            vec![dec!(101)],
            "the close, 100, plus half the spread of 2"
        );
    }

    /// A limit buy at a bar's close rests below the ask its spread gives, as it would against a
    /// book, where without a spread the close itself crosses it.
    #[tokio::test]
    async fn a_limit_at_the_close_of_a_bar_with_a_spread_rests_below_its_ask() {
        for (spread, expected) in [(Some(dec!(2)), vec![]), (None, vec![dec!(100)])] {
            let bar = [dec!(95), dec!(105), dec!(90), dec!(100)];
            let source = match spread {
                Some(spread) => candle_with_spread(10, bar, dec!(1), spread),
                None => candle(10, bar),
            };
            let mut harness = Harness::with_config(crossing(config(0)), vec![source]);

            assert_eq!(harness.next().await, Some("snapshot"));
            assert_eq!(harness.next().await, Some("market"));

            harness.clock.advance_to(at(10));
            harness.send_limit(dec!(100));

            let events = harness.rest_events().await;
            assert_eq!(trade_prices(&events), expected, "spread {spread:?}");
        }
    }

    /// A bar's spread is part of the bar, so it does not make a bar reported with zero volume
    /// fresh: a market order sent after one waits for the next bar something traded in, and
    /// crosses that bar's spread, not the one carried forward.
    #[tokio::test]
    async fn a_spread_on_a_bar_where_nothing_traded_does_not_make_its_market_fresh() {
        let mut harness = Harness::with_config(
            crossing(stale_wait_config()),
            vec![
                candle_with_spread(
                    10,
                    [dec!(95), dec!(105), dec!(90), dec!(100)],
                    dec!(1),
                    dec!(2),
                ),
                candle_with_spread(20, [dec!(100); 4], Decimal::ZERO, dec!(2)),
                candle_with_spread(
                    30,
                    [dec!(102), dec!(110), dec!(98), dec!(108)],
                    dec!(1),
                    dec!(4),
                ),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(20));
        harness.send_market(
            dec!(100),
            TimeInForce::GoodUntilCancelled { post_only: false },
        );

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                // Held, not filled at the stale bar's 101...
                "balance",
                "order",
                // ...until the fresh bar at 30 releases it.
                "market",
                "after_drain",
                "balance",
                "balance",
                "trade",
                "order",
            ],
        );
        assert_eq!(
            trade_prices(&events),
            vec![dec!(110)],
            "the fresh bar's close, 108, plus half its spread of 4"
        );
    }

    /// An immediate-or-cancel order on a bar reported with zero volume is refused, its spread
    /// notwithstanding.
    #[tokio::test]
    async fn an_immediate_order_on_a_bar_where_nothing_traded_is_refused_whatever_its_spread() {
        let mut harness = Harness::with_config(
            crossing(stale_wait_config()),
            vec![
                candle_with_spread(
                    10,
                    [dec!(95), dec!(105), dec!(90), dec!(100)],
                    dec!(1),
                    dec!(2),
                ),
                candle_with_spread(20, [dec!(100); 4], Decimal::ZERO, dec!(2)),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(20));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert!(trade_prices(&events).is_empty());
        assert!(
            matches!(
                last_order_state(&events),
                OrderState::Inactive(InactiveOrderState::OpenFailed(_))
            ),
            "{:?}",
            last_order_state(&events)
        );
    }

    /// A market order held for the next bar crosses half that bar's spread around its open.
    #[tokio::test]
    async fn a_market_order_held_for_the_next_bar_crosses_half_its_spread() {
        let mut harness = Harness::with_config(
            crossing(next_bar_config(0)),
            vec![
                candle_with_spread(
                    10,
                    [dec!(95), dec!(105), dec!(90), dec!(100)],
                    dec!(1),
                    dec!(2),
                ),
                candle_with_spread(
                    20,
                    [dec!(102), dec!(110), dec!(98), dec!(108)],
                    dec!(1),
                    dec!(4),
                ),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            trade_prices(&events),
            vec![dec!(104)],
            "the next bar's open, 102, plus half its spread of 4"
        );
    }

    /// Two timeframes close together, and an order is sent on the first. The second candle opened
    /// before the order was sent, whichever timeframe it is of, so the order waits for the next.
    #[tokio::test]
    async fn a_market_order_sent_between_two_candles_of_one_instant_waits_for_the_next_bar() {
        let lasting = |millis, mut timed: Timed<EngineEvent<DataKind>>| {
            let EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                kind: DataKind::Candle(candle),
                ..
            })) = &mut timed.value
            else {
                panic!("not a candle: {timed:?}");
            };
            candle.period = Some(std::time::Duration::from_millis(millis));
            timed
        };
        for (first, second) in [(5, 10), (10, 5)] {
            let mut harness = Harness::with_config(
                next_bar_config(0),
                vec![
                    lasting(
                        first,
                        candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                    ),
                    lasting(
                        second,
                        candle(10, [dec!(50), dec!(105), dec!(50), dec!(100)]),
                    ),
                    lasting(5, candle(15, [dec!(102), dec!(110), dec!(98), dec!(108)])),
                ],
            );

            assert_eq!(harness.next().await, Some("snapshot"));
            assert_eq!(harness.next().await, Some("market"));

            harness.clock.advance_to(at(10));
            harness.send_open(dec!(100));

            let events = harness.rest_events().await;
            assert_eq!(
                trade_prices(&events),
                vec![dec!(102)],
                "{first}ms before {second}ms"
            );
        }
    }

    /// A market order still held when the source ends is answered as expired, so no request the
    /// runner accepted is left without an end.
    #[tokio::test]
    async fn a_market_order_still_held_when_the_data_ends_is_expired() {
        let mut harness = Harness::with_config(
            next_bar_config(0),
            vec![candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)])],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec!["after_drain", "balance", "order", "balance", "order"],
        );
        assert!(
            matches!(
                last_order_state(&events),
                OrderState::Inactive(InactiveOrderState::Expired(expired))
                    if expired.reason == Some(rustrade_execution::order::state::EndReason::RunEnded)
            ),
            "the run's end, not a venue's reason: {:?}",
            last_order_state(&events)
        );
        assert!(trade_prices(&events).is_empty());
    }

    /// A trade between two bars moves the market but releases nothing, so its event is shown at
    /// once, as every event without a held order is.
    #[tokio::test]
    async fn a_trade_between_bars_does_not_release_a_held_market_order() {
        let mut harness = Harness::with_config(
            next_bar_config(0),
            vec![
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                market(15, dec!(101)),
                candle(20, [dec!(102), dec!(110), dec!(98), dec!(108)]),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "balance",
                "order",
                "market",
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
        );
        assert_eq!(trade_prices(&events), vec![dec!(102)]);
    }

    /// The same candle sent twice is one bar, so its repeat releases nothing: an order sent on the
    /// first waits for the bar after it.
    #[tokio::test]
    async fn a_repeated_candle_does_not_release_a_held_market_order() {
        let mut harness = Harness::with_config(
            next_bar_config(0),
            vec![
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                candle(10, [dec!(95), dec!(105), dec!(90), dec!(100)]),
                candle(20, [dec!(102), dec!(110), dec!(98), dec!(108)]),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "balance",
                "order",
                // The repeat, shown at once with nothing filled...
                "market",
                // ...and the fill the next bar released, before that bar.
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
        );
        assert_eq!(trade_prices(&events), vec![dec!(102)]);
    }

    /// A bar that releases no held market order is shown before the resting fill it causes, as a
    /// tick is: only a bar that released one is held back behind it.
    #[tokio::test]
    async fn a_bar_that_releases_nothing_is_shown_before_the_resting_fill_it_causes() {
        let mut harness = Harness::new(
            0,
            vec![
                candle(10, [dec!(200), dec!(210), dec!(195), dec!(200)]),
                candle(20, [dec!(95), dec!(100), dec!(85), dec!(90)]),
                candle(30, [dec!(200), dec!(210), dec!(195), dec!(200)]),
            ],
        );

        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // 200 closed, so a bid at 100 is not marketable and rests.
        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        assert_eq!(
            harness.rest().await,
            vec![
                "balance",
                "order",
                // The bar closing at 90, which crosses the bid...
                "market",
                // ...and only then the fill it caused.
                "balance",
                "balance",
                "trade",
                "order",
                "market",
                "after_drain"
            ],
        );
    }

    /// A trade of `amount` at `price`, `millis` in.
    fn sized_market(millis: i64, price: Decimal, amount: Decimal) -> Timed<EngineEvent<DataKind>> {
        Timed::new(
            EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                time_exchange: at(millis),
                time_received: at(millis),
                exchange: EXCHANGE,
                instrument: instrument_key(),
                kind: DataKind::Trade(PublicTrade {
                    id: "t".into(),
                    price,
                    amount,
                    side: None,
                }),
            })),
            at(millis),
        )
    }

    /// Under a volume cap, a feed's trade sizes reach the venue through the runner: a resting
    /// order a small print reaches fills that much and keeps resting, and a later print fills the
    /// rest and ends it.
    #[tokio::test]
    async fn a_capped_resting_order_fills_in_parts_from_the_sizes_of_the_feeds_trades() {
        let config = config(0).with_resting_liquidity(RestingLiquidity::Capped {
            bar_share: BarShare::new(dec!(0.1)).unwrap(),
        });
        let mut harness = Harness::with_config(
            config,
            vec![
                market(10, dec!(200)),
                sized_market(20, dec!(90), dec!(0.004)),
                sized_market(30, dec!(90), dec!(5)),
            ],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        // 200 traded, so a bid at 100 rests, for 0.01.
        harness.clock.advance_to(at(10));
        harness.send_limit(dec!(100));

        let events = harness.rest_events().await;
        let quantities: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(trade),
                    ..
                })) => Some(trade.quantity),
                _ => None,
            })
            .collect();
        assert_eq!(quantities, vec![dec!(0.004), dec!(0.006)]);
        assert_eq!(trade_prices(&events), vec![dec!(100), dec!(100)]);
        assert!(
            matches!(
                last_order_state(&events),
                OrderState::Inactive(InactiveOrderState::FullyFilled(_))
            ),
            "{:?}",
            last_order_state(&events)
        );
    }

    /// The instant stamped on each order deadline in `events`, in delivery order.
    fn deadline_times(events: &[EngineEvent<DataKind>]) -> Vec<Timestamp> {
        events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::OrderDeadline(deadline),
                    ..
                })) => Some(deadline.deadline),
                _ => None,
            })
            .collect()
    }

    /// An order's deadline falls `cancel_after` after it was sent, between ticks if that is
    /// where it falls, and a tick at the deadline's instant follows it.
    #[tokio::test]
    async fn an_order_deadline_falls_cancel_after_the_open_was_sent() {
        let mut harness = Harness::new(
            0,
            vec![
                market(10, dec!(200)),
                market(500, dec!(200)),
                market(700, dec!(200)),
            ],
        );
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit_cancelled_after(dec!(1), 490);

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "balance",
                "order",
                "deadline",
                "market",
                "market",
                "after_drain"
            ],
            "the deadline at 500 precedes the tick at 500"
        );
        assert_eq!(deadline_times(&events), vec![at(500)]);
    }

    /// With latency, the deadline still counts from when the open left, not when it arrived;
    /// one shorter than the trip to the venue is emitted when the open arrives, ahead of the
    /// venue's answer.
    #[tokio::test]
    async fn an_order_deadline_counts_from_when_the_open_left() {
        let mut harness = Harness::new(200, vec![market(10, dec!(200)), market(900, dec!(200))]);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        // Sent at 10, at the venue at 110, answered at 210.
        harness.send_limit_cancelled_after(dec!(1), 300);
        harness.send_limit_cancelled_after(dec!(1), 50);

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec![
                "deadline", // the short one, at the open's arrival
                "balance",
                "order",
                "balance",
                "order",
                "deadline",
                "market",
                "after_drain"
            ],
        );
        assert_eq!(deadline_times(&events), vec![at(110), at(310)]);
    }

    /// The venue's answer to an open at the deadline's instant reaches the `Engine` first: a
    /// zero `cancel_after` falls due as the open is answered, and follows the answer.
    #[tokio::test]
    async fn an_answer_at_the_deadlines_instant_precedes_it() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(500, dec!(200))]);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit_cancelled_after(dec!(1), 0);

        let events = harness.rest_events().await;
        assert_eq!(
            events.iter().map(label).collect::<Vec<_>>(),
            vec!["balance", "order", "deadline", "market", "after_drain"],
        );
        assert_eq!(deadline_times(&events), vec![at(10)]);
    }

    /// An open the venue refuses has no deadline, as live.
    #[tokio::test]
    async fn a_refused_open_has_no_deadline() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(900, dec!(200))]);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        // 0.01 at two billion costs twenty million, twice the quote balance.
        harness.send_limit_cancelled_after(dec!(2_000_000_000), 100);

        let events = harness.rest_events().await;
        assert!(
            matches!(last_order_state(&events), OrderState::Inactive(_)),
            "the open is refused: {events:?}"
        );
        assert!(deadline_times(&events).is_empty(), "{events:?}");
    }

    /// Simulated time ends with the source: a deadline after the last source event is not emitted.
    #[tokio::test]
    async fn an_order_deadline_after_the_last_source_event_is_not_emitted() {
        let mut harness = Harness::new(0, vec![market(10, dec!(200)), market(100, dec!(200))]);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        harness.send_limit_cancelled_after(dec!(1), 490);

        assert_eq!(
            harness.rest().await,
            vec!["balance", "order", "market", "after_drain"],
        );
    }

    /// An open held behind a group's cancel is timed from when it is sent, once the cancel's
    /// answer is back.
    #[tokio::test]
    async fn a_groups_open_is_timed_from_when_it_is_sent() {
        let mut harness = Harness::new(200, vec![market(10, dec!(200)), market(900, dec!(200))]);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.next().await, Some("market"));

        harness.clock.advance_to(at(10));
        let resting = harness.send_limit(dec!(1));
        assert_eq!(harness.next().await, Some("balance"));
        assert_eq!(harness.next().await, Some("order"));

        // Sent at 210: the cancel acts at 310 and is answered at 410, when the open leaves.
        harness.clock.advance_to(at(210));
        let exit = ClientOrderId::random();
        let ExecutionRequest::CancelThenOpen(mut group) =
            cancel_then_open(harness.exchange, &[&resting], &[&exit])
        else {
            unreachable!("cancel_then_open builds a group");
        };
        group.opens[0].state.cancel_after = Some(std::time::Duration::from_millis(300));
        harness.send(ExecutionRequest::CancelThenOpen(group));

        let events = harness.rest_events().await;
        assert_eq!(deadline_times(&events), vec![at(710)], "{events:?}");
    }

    /// A candle closing at `secs` that lasted `period` seconds, or does not say.
    fn lasting(
        secs: i64,
        [open, high, low, close]: [i64; 4],
        period: Option<u64>,
    ) -> Timed<EngineEvent<DataKind>> {
        let time = at(secs * 1000);
        Timed::new(
            EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                time_exchange: time,
                time_received: time,
                exchange: EXCHANGE,
                instrument: instrument_key(),
                kind: DataKind::Candle(
                    Candle::new(time, open.into(), high.into(), low.into(), close.into())
                        .with_volume(Some(dec!(1)))
                        .with_period(period.map(std::time::Duration::from_secs)),
                ),
            })),
            time,
        )
    }

    /// The strategy's minute bar closing at `secs`.
    fn minute(secs: i64, ohlc: [i64; 4]) -> Timed<EngineEvent<DataKind>> {
        lasting(secs, ohlc, Some(60))
    }

    /// The venue feed's one-second bar closing at `secs`.
    fn second(secs: i64, ohlc: [i64; 4]) -> Timed<EngineEvent<DataKind>> {
        lasting(secs, ohlc, Some(1))
    }

    const FLAT: [i64; 4] = [100, 100, 100, 100];
    const DIP: [i64; 4] = [100, 100, 95, 100];

    type FeedItem = Result<MarketStreamEvent<InstrumentIndex, DataKind>, RustradeError>;

    fn feed_items(events: Vec<Timed<EngineEvent<DataKind>>>) -> Vec<FeedItem> {
        events
            .into_iter()
            .map(|timed| match timed.value {
                EngineEvent::Market(event) => Ok(event),
                other => panic!("not market data: {other:?}"),
            })
            .collect()
    }

    impl Harness {
        /// The same harness, with a venue feed that is not ready the first time each item is asked
        /// for, as one read from a file or a network is not.
        fn with_feed(self, items: Vec<FeedItem>) -> Self {
            let feed = futures::StreamExt::then(stream::iter(items), |item| async move {
                tokio::task::yield_now().await;
                item
            });
            Self {
                runner: self.runner.with_venue_feed(feed),
                ..self
            }
        }

        /// Read up to and including the first market event, and advance the clock to it.
        async fn open_session(&mut self) {
            assert_eq!(self.next().await, Some("snapshot"));
            let first = self.runner.next().await.expect("the source has an event");
            self.follow(&first);
            assert_eq!(label(&first), "market");
        }

        /// Move the clock to `event`, as the `Engine` does when it processes one.
        fn follow(&self, event: &EngineEvent<DataKind>) {
            match event {
                EngineEvent::Market(MarketStreamEvent::Item(event)) => {
                    self.clock.advance_to(event.time_exchange);
                }
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(trade),
                    ..
                })) => self.clock.advance_to(trade.time_exchange),
                _ => {}
            }
        }
    }

    /// The price and time of every trade in a run, in seconds.
    fn trades(events: &[EngineEvent<DataKind>]) -> Vec<(Decimal, i64)> {
        events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(trade),
                    ..
                })) => Some((trade.price, trade.time_exchange.as_second())),
                _ => None,
            })
            .collect()
    }

    /// The periods and volumes of a venue feed's bars reach the venue through the runner, where
    /// they price a market order's size and limit it. The strategy's bar over the same trading
    /// adds nothing.
    #[tokio::test]
    async fn a_market_order_pays_for_its_share_of_the_venue_feeds_volume() {
        let impact = MarketImpactConfig::new(dec!(0.002))
            .and_then(|impact| impact.with_window(std::time::Duration::from_secs(3)))
            .unwrap();
        let high = [102, 102, 102, 102];
        let mut harness = Harness::with_config(
            config(0).with_market_impact(impact),
            vec![minute(60, FLAT), minute(120, high), minute(180, high)],
        )
        .with_feed(feed_items(vec![
            second(118, FLAT),
            second(119, [100, 102, 100, 102]),
            second(120, high),
        ]));
        harness.open_session().await;
        let bar = harness.runner.next().await.expect("the second minute");
        harness.follow(&bar);
        harness.send_market(dec!(102), TimeInForce::ImmediateOrCancel);

        let events = harness.rest_events().await;
        let fills: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
                    kind: AccountEventKind::Trade(trade),
                    ..
                })) => Some((trade.quantity, trade.price.round_dp(4))),
                _ => None,
            })
            .collect();
        // Of the 0.01 asked for, a five-hundredth of the 3 that traded, at a volatility of 2%.
        assert_eq!(fills, [(dec!(0.006), dec!(102.0304))]);
    }

    /// The events of `items`, as a caller holds them.
    fn past(items: Vec<Timed<EngineEvent<DataKind>>>) -> Vec<MarketEvent<InstrumentIndex>> {
        let items = feed_items(items).into_iter();
        items
            .map(|item| match item {
                Ok(MarketStreamEvent::Item(event)) => event,
                other => panic!("not an event: {other:?}"),
            })
            .collect()
    }

    /// A configuration whose takers pay for their size over three seconds of trading.
    fn impact_config() -> MockExecutionConfig {
        let impact = MarketImpactConfig::new(dec!(0.5))
            .and_then(|impact| impact.with_window(std::time::Duration::from_secs(3)))
            .unwrap();
        config(0).with_market_impact(impact)
    }

    /// Three seconds of bars ending at the session's start, with a move of 2%.
    fn before_the_start() -> Vec<Timed<EngineEvent<DataKind>>> {
        vec![
            second(-2, FLAT),
            second(-1, [100, 102, 100, 102]),
            second(0, [102, 102, 102, 102]),
        ]
    }

    /// With what traded before the start, an order sent at the first bar is filled, and pays for
    /// its size. Without it, the venue refuses it. The `Engine` is shown none of it.
    #[tokio::test]
    async fn market_history_lets_an_order_take_at_the_first_bar() {
        let history = MarketHistory::new(past(before_the_start()));
        for (options, expected) in [
            (SimVenueOptions::default(), vec![]),
            (
                SimVenueOptions::default().with_market_history(history),
                // 0.01 of the 3 that traded before the first bar, in the window with it.
                vec![(dec!(102.0393), 60)],
            ),
        ] {
            let source = vec![second(60, [102, 102, 102, 102]), minute(120, FLAT)];
            let mut harness = Harness::with_options(impact_config(), options, source);
            harness.open_session().await;
            harness.send_market(dec!(102), TimeInForce::ImmediateOrCancel);
            let events = harness.rest_events().await;
            let fills: Vec<_> = trades(&events)
                .into_iter()
                .map(|(price, at)| (price.round_dp(4), at))
                .collect();
            assert_eq!(fills, expected);
            assert_eq!(harness.runner.error(), None);
        }
    }

    #[test]
    #[should_panic(expected = "into the session that starts at")]
    fn market_history_that_goes_on_past_the_start_panics() {
        let history = MarketHistory::new(past(vec![second(1, FLAT)]));
        let options = SimVenueOptions::default().with_market_history(history);
        Harness::with_options(impact_config(), options, vec![]);
    }

    /// A venue counts what the history holds of its own instruments, and is refused one that holds
    /// nothing of them, one of an instrument that is not indexed, and one it has no use for.
    #[test]
    fn a_venue_is_refused_market_history_that_fills_nothing() {
        let instruments = IndexedInstruments::new([
            instrument(EXCHANGE, "btc", "usdt"),
            instrument(ExchangeId::Kraken, "btc", "usdt"),
        ]);
        let index_on = |exchange| {
            let listed = instruments.instruments().iter();
            let mut listed = listed.filter(|listed| listed.value.exchange.value == exchange);
            listed.next().unwrap().key
        };
        let added = |config, instruments_of: &[InstrumentIndex]| {
            let events = instruments_of.iter().flat_map(|index| {
                let events = past(before_the_start()).into_iter();
                events.map(|event| MarketEvent {
                    instrument: *index,
                    ..event
                })
            });
            let history = MarketHistory::new(events);
            let options = SimVenueOptions::default().with_market_history(history);
            SimExecutionBuilder::new(&instruments)
                .add_venue_with_options(config, options)
                .map(drop)
        };
        let refused = |config, instruments_of: &[InstrumentIndex]| {
            added(config, instruments_of).unwrap_err().to_string()
        };
        let (own, other) = (index_on(EXCHANGE), index_on(ExchangeId::Kraken));

        assert!(added(impact_config(), &[other, own]).is_ok());
        for none in [&[][..], &[other]] {
            let reason = refused(impact_config(), none);
            assert!(
                reason.contains("no bar or trade of an instrument"),
                "{reason}"
            );
        }
        let reason = refused(impact_config(), &[own, InstrumentIndex::new(2)]);
        assert!(reason.contains("names instrument 2, and 2 are"), "{reason}");
        let reason = refused(config(0), &[own]);
        assert!(reason.contains("market_impact"), "{reason}");
    }

    /// History in any order is read by time, and trading told twice counts once.
    #[test]
    fn market_history_is_read_in_order_of_time() {
        let filled = |events| {
            let instruments = IndexedInstruments::new([instrument(EXCHANGE, "btc", "usdt")]);
            let history = MarketHistory::new(past(events));
            let options = SimVenueOptions::default().with_market_history(history);
            let venues = SimExecutionBuilder::new(&instruments)
                .add_venue_with_options(impact_config(), options)
                .unwrap()
                .build()
                .venues;
            let venues = with_histories_counted(venues, at(0)).unwrap();
            venues[0].venue.snapshot()
        };
        let mut backwards = before_the_start();
        backwards.reverse();
        backwards.extend(before_the_start());
        assert_eq!(filled(backwards), filled(before_the_start()));
    }

    /// Of trades and quotes, only what traded is history.
    #[test]
    fn market_history_reads_trades_and_leaves_quotes_out() {
        let event = |secs: i64, kind| MarketEvent {
            time_exchange: at(secs * 1000),
            time_received: at(secs * 1000),
            exchange: EXCHANGE,
            instrument: instrument_key(),
            kind,
        };
        let trade = |price| {
            DataKind::Trade(PublicTrade {
                id: "1".into(),
                price,
                amount: dec!(2),
                side: None,
            })
        };
        let level = |price| Some(rustrade_data::books::Level::new(price, dec!(1)));
        let quote = DataKind::OrderBookL1(rustrade_data::subscription::book::OrderBookL1 {
            last_update_time: at(0),
            best_bid: level(dec!(99)),
            best_ask: level(dec!(101)),
        });
        let history = MarketHistory::new([
            event(-2, trade(dec!(100))),
            event(-1, quote.clone()),
            event(-1, trade(dec!(101))),
        ]);
        assert_eq!(history.len(), 2);
        assert!(!history.is_empty());
        assert!(MarketHistory::new([event(-1, quote)]).is_empty());
        assert_eq!(
            format!("{history:?}"),
            "MarketHistory { len: 2, first: Some(1969-12-31T23:59:58Z), \
             last: Some(1969-12-31T23:59:59Z) }"
        );
    }

    /// An order is matched against the venue feed at the feed's own instants, by bar or by trade,
    /// and the strategy's bar over the same trading fills nothing more. The `Engine` is shown the
    /// fill and never the feed.
    #[tokio::test]
    async fn an_order_is_matched_against_the_venue_feed_which_the_engine_is_never_shown() {
        let bars = vec![second(70, FLAT), second(80, DIP), second(120, FLAT)];
        let trades_only = vec![market(70_000, dec!(100)), market(80_000, dec!(95))];
        for feed in [bars, trades_only] {
            let mut harness = Harness::new(0, vec![minute(60, FLAT), minute(120, DIP)])
                .with_feed(feed_items(feed));
            harness.open_session().await;
            harness.send_limit(dec!(97));

            let events = harness.rest_events().await;
            assert_eq!(trades(&events), [(dec!(97), 80)]);
            assert_eq!(
                events.iter().map(label).collect::<Vec<_>>(),
                [
                    "balance",
                    "order",
                    "balance",
                    "balance",
                    "trade",
                    "order",
                    "market",
                    "after_drain"
                ]
            );
            assert_eq!(harness.runner.error(), None);
        }
    }

    /// An order that arrives between two events of the feed is matched against the later one only.
    #[tokio::test]
    async fn an_order_meets_only_the_venue_feed_after_it_arrives() {
        // Ten seconds each way: an order sent at 60 arrives at 70.
        let run = |dip_at| async move {
            let feed = (61..=120)
                .map(|secs| second(secs, if secs == dip_at { DIP } else { FLAT }))
                .collect();
            let mut harness = Harness::new(20_000, vec![minute(60, FLAT), minute(120, DIP)])
                .with_feed(feed_items(feed));
            harness.open_session().await;
            harness.send_limit(dec!(97));
            trades(&harness.rest_events().await)
        };
        assert_eq!(run(65).await, []);
        assert_eq!(run(75).await, [(dec!(97), 75)]);
    }

    /// An order sent in reply to a fill between two of the strategy's bars meets the feed after it.
    #[tokio::test]
    async fn an_order_sent_in_reply_to_a_fill_meets_the_rest_of_the_venue_feed() {
        let mut harness =
            Harness::new(0, vec![minute(60, FLAT), minute(120, DIP)]).with_feed(feed_items(vec![
                second(80, DIP),
                second(90, FLAT),
                second(100, DIP),
            ]));
        harness.open_session().await;
        harness.send_limit(dec!(97));

        let mut events = Vec::new();
        while let Some(event) = harness.runner.next().await {
            harness.follow(&event);
            if label(&event) == "trade" && trades(&events).is_empty() {
                harness.send_limit(dec!(96));
            }
            events.push(event);
        }
        assert_eq!(trades(&events), [(dec!(97), 80), (dec!(96), 100)]);
    }

    /// At one instant the venues are given their feed before the strategy's bar, so the feed's bar
    /// is the next bar a held market order fills at.
    #[tokio::test]
    async fn the_venue_feed_goes_ahead_of_the_source_at_one_instant() {
        let mut harness = Harness::with_config(
            next_bar_config(0),
            vec![minute(60, FLAT), minute(120, [99, 110, 90, 105])],
        )
        .with_feed(feed_items(vec![second(120, [103, 105, 103, 105])]));
        harness.open_session().await;
        harness.send_open(dec!(100));

        let events = harness.rest_events().await;
        assert_eq!(trades(&events), [(dec!(103), 120)]);
    }

    /// Where the feed has nothing over a whole bar, the strategy's bar is matched itself.
    #[tokio::test]
    async fn a_bar_the_venue_feed_has_nothing_over_is_matched_itself() {
        let mut harness = Harness::new(0, vec![minute(60, FLAT), minute(120, DIP)])
            .with_feed(feed_items(vec![second(60, FLAT)]));
        harness.open_session().await;
        harness.send_limit(dec!(97));
        assert_eq!(trades(&harness.rest_events().await), [(dec!(97), 120)]);
        assert_eq!(harness.runner.error(), None);
    }

    /// A trade beside quotes is evidence for an order only where the venue models the queue.
    /// Elsewhere the strategy's bar over it is matched itself, at the bar's own instant.
    #[tokio::test]
    async fn trades_beside_quotes_fill_an_order_only_where_the_queue_is_modelled() {
        use rustrade_data::{books::Level, subscription::book::OrderBookL1};
        use rustrade_execution::fill::QueueModel;

        for (queue, filled_at) in [(QueueModel::Displayed, 80), (QueueModel::default(), 120)] {
            let quote = Timed::new(
                EngineEvent::Market(MarketStreamEvent::Item(MarketEvent {
                    time_exchange: at(70_000),
                    time_received: at(70_000),
                    exchange: EXCHANGE,
                    instrument: instrument_key(),
                    kind: DataKind::OrderBookL1(OrderBookL1 {
                        last_update_time: at(70_000),
                        best_bid: Some(Level::new(dec!(99), dec!(1))),
                        best_ask: Some(Level::new(dec!(101), dec!(1))),
                    }),
                })),
                at(70_000),
            );
            let mut harness = Harness::with_config(
                config(0).with_resting_queue(queue),
                vec![minute(60, FLAT), minute(120, DIP)],
            )
            .with_feed(feed_items(vec![quote, market(80_000, dec!(95))]));
            harness.open_session().await;
            harness.send_limit(dec!(97));
            let events = harness.rest_events().await;
            assert_eq!(trades(&events), [(dec!(97), filled_at)], "{queue:?}");
            let taken = harness.runner.core.venue_feed.has_prints(instrument_key());
            assert_eq!(taken, queue == QueueModel::Displayed, "{queue:?}");
        }
    }

    /// The session is the source's at both ends, and a gap the feed reports changes nothing.
    #[tokio::test]
    async fn the_venue_feed_is_read_within_the_source_s_session() {
        let mut items = feed_items(vec![second(-10, DIP), second(-20, DIP), second(60, FLAT)]);
        items.push(Ok(MarketStreamEvent::Reconnecting(EXCHANGE)));
        items.extend(feed_items(vec![second(120, FLAT), second(130, DIP)]));
        let mut harness =
            Harness::new(0, vec![minute(60, FLAT), minute(120, FLAT)]).with_feed(items);
        assert_eq!(harness.next().await, Some("snapshot"));
        assert_eq!(harness.venue_market(), None);
        let first = harness.runner.next().await.unwrap();
        harness.follow(&first);
        harness.send_limit(dec!(97));

        assert_eq!(
            harness.rest().await,
            ["balance", "order", "market", "after_drain"],
            "the feed's dip at 130 is after the last source event"
        );
        assert_eq!(harness.runner.error(), None);
    }

    /// Each event of the feed moves simulated time on, so fills spread over a long gap in the
    /// source are not a feedback cycle.
    #[tokio::test]
    async fn an_event_of_the_venue_feed_starts_a_fresh_feedback_budget() {
        let feed = (1..=5).map(|n| second(60 + n, [100, 100, 100 - 2 * n, 100 - 2 * n]));
        let mut harness = Harness::new(0, vec![minute(60, FLAT), minute(120, FLAT)])
            .with_feed(feed_items(feed.collect()))
            .with_feedback_limit(12);
        harness.open_session().await;
        for n in 1..=5 {
            harness.send_limit(Decimal::from(101 - 2 * n));
        }

        let events = harness.rest_events().await;
        assert_eq!(harness.runner.error(), None);
        assert_eq!(
            trades(&events)
                .iter()
                .map(|trade| trade.1)
                .collect::<Vec<_>>(),
            [61, 62, 63, 64, 65]
        );
    }

    #[tokio::test]
    async fn a_venue_feed_that_cannot_be_used_abandons_the_run() {
        let elsewhere = {
            let mut items = feed_items(vec![second(70, FLAT)]);
            if let Ok(MarketStreamEvent::Item(event)) = &mut items[0] {
                event.instrument = InstrumentIndex::new(7);
            }
            items
        };
        let failure = RustradeError::BacktestMarketData("page 3 failed".to_string());
        let bare = |secs: i64| VenueFeedError::BarWithoutPeriod {
            instrument: instrument_key(),
            time: at(secs * 1000),
        };
        let unreached = |early, unlisted| VenueFeedError::ReachedNoVenue { early, unlisted };
        let source = || vec![minute(60, FLAT), minute(120, DIP)];
        let cases: Vec<(&str, Vec<_>, Vec<FeedItem>, RustradeError)> = vec![
            (
                "a bar with no period, at the instant of the feed's last bar",
                vec![minute(60, FLAT), lasting(120, DIP, None)],
                feed_items(vec![second(120, FLAT)]),
                bare(120).into(),
            ),
            (
                "a bar with no period, after the feed's last bar",
                vec![minute(60, FLAT), lasting(120, DIP, None)],
                feed_items(vec![second(119, FLAT)]),
                bare(120).into(),
            ),
            (
                "a feed out of order",
                source(),
                feed_items(vec![second(80, FLAT), second(70, FLAT)]),
                VenueFeedError::NotAscending {
                    time: at(70_000),
                    previous: at(80_000),
                }
                .into(),
            ),
            (
                "a feed that fails",
                source(),
                vec![Err(failure.clone())],
                failure,
            ),
            (
                "a feed of earlier dates",
                source(),
                feed_items(vec![second(-20, FLAT), second(-10, FLAT)]),
                unreached(2, 0).into(),
            ),
            (
                "a feed of later dates",
                source(),
                feed_items(vec![second(121, FLAT)]),
                unreached(0, 0).into(),
            ),
            (
                "a feed of another instrument",
                source(),
                elsewhere,
                unreached(0, 1).into(),
            ),
            ("an empty feed", source(), vec![], unreached(0, 0).into()),
        ];
        for (name, source, feed, expected) in cases {
            let mut harness = Harness::new(0, source).with_feed(feed);
            let labels = harness.rest().await;
            assert_eq!(harness.runner.error(), Some(&expected), "{name}");
            assert!(!labels.contains(&"after_drain"), "{name}: {labels:?}");
            assert_eq!(harness.next().await, None, "{name}");
        }
    }

    /// A bar with no period is the caller's choice where there is no feed on its instrument.
    #[tokio::test]
    async fn a_bar_with_no_period_is_taken_without_a_venue_feed() {
        let source = vec![lasting(60, FLAT, None), lasting(120, DIP, None)];
        let mut harness = Harness::new(0, source);
        harness.open_session().await;
        assert_eq!(harness.rest().await, ["market", "after_drain"]);
        assert_eq!(harness.runner.error(), None);
    }
}
