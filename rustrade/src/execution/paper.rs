//! Paper trading: the simulated venue a backtest uses, run on a live market and a live clock.
//!
//! [`PaperMarketFeed::tap`] wraps the market stream the `Engine` is fed, and
//! [`ExecutionBuilder::add_paper`](crate::execution::builder::ExecutionBuilder::add_paper) adds a
//! paper venue that trades on what the tap observes. Resting limit orders fill as the market
//! crosses them, and spot margin, interest, fees and the stale-market policies behave as they do in
//! a backtest of the same configuration.

use crate::{
    engine::state::position::EngineCheckpoint,
    execution::sim::{
        SimVenueOptions,
        market::{FoldSplit, FoldedSplits, VenueMarketUpdate, observe},
    },
};
use fnv::FnvHashMap;
use futures::Stream;
use jiff::Timestamp;
use rustrade_data::streams::{consumer::MarketStreamEvent, reconnect};
use rustrade_execution::{
    borrow_capacity::BorrowCapacity,
    client::mock::{
        request_borrow_capacity, request_checkpoint, request_corporate_action,
        request_exercise_instruction,
    },
    corporate_action::VenueCorporateAction,
    error::{ConnectivityError, UnindexedClientError},
    exchange::mock::{
        CorporateActionResponse, MockExchangeClock,
        request::{MockExchangeRequest, OnApplied},
    },
    exercise::{ExerciseAck, ExerciseInstruction},
    map::ExecutionInstrumentMap,
    market::{MarketObservation, VenueTradingState},
};
use rustrade_instrument::{
    Side,
    corporate_action::{CorporateActionKind, SplitRoundingPolicy},
    exchange::ExchangeId,
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use smol_str::SmolStr;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};
use tokio::sync::{broadcast, mpsc};

/// What a [`PaperMarketTap`] tells the venues subscribed to its feed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "`Observation` is the variant nearly every update is, one per market tick, and the \
              small ones are rare: boxing it would allocate on every tick to shrink them"
)]
pub(crate) enum PaperMarketUpdate {
    /// The market of one instrument, as the tap has folded it from the events seen so far.
    Observation {
        instrument: InstrumentIndex,
        observation: MarketObservation,
        /// The splits the tap was told of since the observation before, by the instrument split
        /// and the action's id. It has restated its market for each, so this observation and every
        /// one after it are on their scale. Carried here rather than sent by itself, so that a
        /// venue that reads the observation cannot have missed it. Empty but at a split.
        restated: Vec<(InstrumentIndex, SmolStr)>,
    },
    /// The stream is reconnecting to `0`, the exchange the market data comes from, so nothing more
    /// arrives from it until it is back.
    Reconnecting(ExchangeId),
    /// The stream has ended, so nothing more arrives from any exchange.
    Ended,
}

/// A split a paper venue applied, for the tap feeding it to restate its folds by, and for the
/// venue's own feed to know what to hold back until it has.
#[derive(Debug)]
pub(crate) struct AppliedSplit {
    /// The action's id and the instrument it split: together they tell one split from another.
    id: SmolStr,
    instrument: InstrumentIndex,
    split: FoldSplit,
}

/// The splits a paper venue has booked that the tap feeding it has not yet restated its market for.
///
/// The tap folds on a task of its own, so it can be folding an event at the old scale while the
/// venue books the split, and the observation of it then reaches the venue afterwards. The venue
/// would take it for the first price since the split and trade on it. So its feed holds back the
/// observations of the instruments the split adjusts until one says the tap has restated them: see
/// [`PaperMarketUpdate::Observation`].
#[derive(Debug)]
pub(crate) struct BookedSplits {
    /// Each split as the venue books it, sent from the task that reads this.
    rx: mpsc::UnboundedReceiver<Arc<AppliedSplit>>,
    /// Tells the tap of a split again, for it to say again that it has restated its market.
    splits_tx: mpsc::UnboundedSender<Arc<AppliedSplit>>,
    awaited: Vec<Arc<AppliedSplit>>,
    /// The trading state an observation held back reported last, for the next one let through: a
    /// halt has no price scale, and the feed reports it once.
    trading: FnvHashMap<InstrumentIndex, VenueTradingState>,
}

impl BookedSplits {
    /// The splits a venue on `feed` books, and the sender to tell this of each.
    pub(crate) fn new(feed: &PaperMarketFeed) -> (mpsc::UnboundedSender<Arc<AppliedSplit>>, Self) {
        let (tx, rx) = mpsc::unbounded_channel();
        let booked = Self {
            rx,
            splits_tx: feed.splits_tx.clone(),
            awaited: Vec::new(),
            trading: FnvHashMap::default(),
        };
        (tx, booked)
    }

    fn read_booked(&mut self) {
        while let Ok(split) = self.rx.try_recv() {
            self.awaited.push(split);
        }
    }

    /// `observation` of `instrument` as the venue is to see it, or `None` where it is held back,
    /// as it may still be on the old scale.
    pub(crate) fn let_through(
        &mut self,
        instrument: InstrumentIndex,
        mut observation: MarketObservation,
    ) -> Option<MarketObservation> {
        self.read_booked();
        let mut awaited = self.awaited.iter();
        if awaited.any(|awaited| awaited.split.adjusts(instrument)) {
            if let Some(trading) = observation.trading {
                self.trading.insert(instrument, trading);
            }
            return None;
        }
        if !self.trading.is_empty() {
            let held_back = self.trading.remove(&instrument);
            observation.trading = observation.trading.or(held_back);
        }
        Some(observation)
    }

    /// The tap has restated its market for the split `id` of `instrument`.
    pub(crate) fn restated(&mut self, instrument: InstrumentIndex, id: &SmolStr) {
        self.read_booked();
        self.awaited
            .retain(|awaited| awaited.instrument != instrument || awaited.id != *id);
    }

    /// The venue missed updates, which may have said that the tap restated its market for a split
    /// awaited here. So the tap is asked to say it again.
    pub(crate) fn lagged(&mut self) {
        self.read_booked();
        for awaited in &self.awaited {
            // An error means the tap is gone, and nothing more arrives to hold back.
            let _ = self.splits_tx.send(Arc::clone(awaited));
        }
    }
}

/// The market a [`PaperMarketTap`] observes, for paper venues to subscribe to.
///
/// Made by [`tap`](Self::tap), and passed to
/// [`ExecutionBuilder::add_paper`](crate::execution::builder::ExecutionBuilder::add_paper), which
/// subscribes a venue to it. A venue sees only what the tap observes after it subscribed.
///
/// The feed ends only when the tap and every clone of this handle are dropped. A venue then keeps
/// serving requests on the last market it saw, marked stale as when the stream ends: see
/// [`tap`](Self::tap).
///
/// # A venue that falls behind
/// The feed holds a bounded number of updates for its subscribers. A venue that falls further
/// behind than that misses the oldest, which ends its account stream: see
/// [`MockExchange::new_market_driven`](rustrade_execution::exchange::mock::MockExchange::new_market_driven).
/// Booking an observation is in-memory work, so this needs a feed far faster than the venue, or a
/// venue starved of the CPU.
#[derive(Debug, Clone)]
pub struct PaperMarketFeed {
    tx: broadcast::Sender<PaperMarketUpdate>,
    /// Tells the tap of each split a venue applied.
    splits_tx: mpsc::UnboundedSender<Arc<AppliedSplit>>,
}

impl PaperMarketFeed {
    /// How many updates [`tap`](Self::tap) holds for a subscriber that has not yet read them.
    pub const DEFAULT_CAPACITY: usize = 8192;

    /// Wraps `stream`, returning a stream that yields exactly what `stream` does, and a feed of
    /// the market it observes.
    ///
    /// Feed the returned stream to the `Engine` in place of `stream`. Each market event it yields
    /// is first folded into the market of its instrument, with the same
    /// [`VenueMarketUpdate`] fold a backtest's venue uses, and that market is sent to every
    /// subscribed venue. So a venue has observed an event no later than the `Engine` sees it,
    /// and an event the stream does not yield, because nothing polls it, reaches no venue either.
    ///
    /// The fold runs inline in the task that polls the returned stream, ahead of the `Engine`.
    ///
    /// # An event that arrives late
    /// A live event reaches the venue some time after its own
    /// [`time_exchange`](rustrade_data::event::MarketEvent::time_exchange). The venue dates the
    /// market by that instant, so a bar's low and high fill no order sent after the bar began,
    /// however late the bar comes. What the venue then does is stamped by its own clock: see
    /// [`MarketObservation::as_of`]. A strategy that rests an order in reaction to a bar therefore
    /// sends it into the next one, which tests it on its close alone, as in a backtest with
    /// latency.
    ///
    /// # A feed that goes down
    /// A [`Reconnecting`](reconnect::Event::Reconnecting) event is passed on, and tells each venue
    /// that the exchange it names has stopped delivering. The venue marks every instrument it
    /// trades whose market data comes from that exchange (see
    /// [`Instrument::data_exchange`](rustrade_instrument::instrument::Instrument::data_exchange))
    /// with
    /// [`SimulatedVenue::mark_market_stale`](rustrade_execution::exchange::mock::SimulatedVenue::mark_market_stale).
    /// The end of the stream marks every instrument a venue trades, once.
    ///
    /// - **What the mark does:** under
    ///   [`StaleMarketPolicy::Wait`](rustrade_execution::fill::StaleMarketPolicy::Wait), a marked
    ///   instrument's market is stale however recently it was observed fresh, so an order waits
    ///   for its next fresh observation, or is rejected if its time in force will not wait. Under
    ///   [`StaleMarketPolicy::Off`](rustrade_execution::fill::StaleMarketPolicy::Off) nothing
    ///   changes.
    /// - **What clears it:** the instrument's next fresh observation.
    /// - **Per exchange, not per connection:** a reconnection names only its exchange, and one
    ///   exchange's subscriptions can be spread over several connections. So it marks the
    ///   exchange's instruments on the connections still delivering too, until each one's next
    ///   fresh observation.
    /// - **A connection that stays open but goes silent** reconnects only under
    ///   [`MarketStreamOptions::with_silence_timeout`](rustrade_data::streams::consumer::MarketStreamOptions::with_silence_timeout).
    ///   Without it, such a feed is noticed only by its age.
    ///
    /// A venue sees no market while the stream reconnects, so a price that crossed a resting order
    /// during the gap fills nothing.
    ///
    /// Holds [`DEFAULT_CAPACITY`](Self::DEFAULT_CAPACITY) updates per subscriber; see
    /// [`tap_with_capacity`](Self::tap_with_capacity).
    pub fn tap<MarketStream, Kind>(
        stream: MarketStream,
    ) -> (PaperMarketTap<MarketStream, Kind>, Self)
    where
        MarketStream: Stream<Item = MarketStreamEvent<InstrumentIndex, Kind>>,
        Kind: VenueMarketUpdate,
    {
        Self::tap_with_capacity(stream, Self::DEFAULT_CAPACITY)
    }

    /// [`tap`](Self::tap), holding `capacity` updates for a subscriber that has not yet read them.
    ///
    /// # Panics
    /// If `capacity` is zero.
    pub fn tap_with_capacity<MarketStream, Kind>(
        stream: MarketStream,
        capacity: usize,
    ) -> (PaperMarketTap<MarketStream, Kind>, Self)
    where
        MarketStream: Stream<Item = MarketStreamEvent<InstrumentIndex, Kind>>,
        Kind: VenueMarketUpdate,
    {
        let (tx, _) = broadcast::channel(capacity);
        let (splits_tx, splits_rx) = mpsc::unbounded_channel();
        let tap = PaperMarketTap {
            stream,
            market: FnvHashMap::default(),
            tx: tx.clone(),
            splits_rx,
            splits_applied: FoldedSplits::default(),
            ended: false,
        };
        (tap, Self { tx, splits_tx })
    }

    /// A receiver of every update the tap observes from now on.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<PaperMarketUpdate> {
        self.tx.subscribe()
    }
}

/// A market stream that also sends the market it observes to a [`PaperMarketFeed`].
///
/// Made by [`PaperMarketFeed::tap`], which describes it.
#[pin_project::pin_project]
pub struct PaperMarketTap<MarketStream, Kind>
where
    Kind: VenueMarketUpdate,
{
    #[pin]
    stream: MarketStream,
    market: FnvHashMap<InstrumentIndex, Kind::State>,
    tx: broadcast::Sender<PaperMarketUpdate>,
    /// Splits the venues fed by this tap applied, not yet applied to `market`.
    splits_rx: mpsc::UnboundedReceiver<Arc<AppliedSplit>>,
    /// The splits `market` is already restated for, so one that several venues report is applied
    /// once.
    splits_applied: FoldedSplits<Kind::State>,
    /// Whether the wrapped stream has ended, so that its end is sent once however often the tap is
    /// polled after it.
    ended: bool,
}

/// Manual because the wrapped stream need not be `Debug`, and the fold state says nothing a reader
/// needs beyond how many instruments it holds.
impl<MarketStream, Kind> std::fmt::Debug for PaperMarketTap<MarketStream, Kind>
where
    Kind: VenueMarketUpdate,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PaperMarketTap")
            .field("instruments", &self.market.len())
            .field("subscribers", &self.tx.receiver_count())
            .finish_non_exhaustive()
    }
}

impl<MarketStream, Kind> Stream for PaperMarketTap<MarketStream, Kind>
where
    MarketStream: Stream<Item = MarketStreamEvent<InstrumentIndex, Kind>>,
    Kind: VenueMarketUpdate,
{
    type Item = MarketStreamEvent<InstrumentIndex, Kind>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        let item = ready!(this.stream.poll_next(cx));

        let update = match &item {
            Some(reconnect::Event::Item(event)) => {
                // Before the fold: a venue holds the new scale from the moment it reports a split.
                let mut restated = Vec::new();
                while let Ok(applied) = this.splits_rx.try_recv() {
                    this.splits_applied.restate::<Kind>(
                        applied.instrument,
                        &applied.id,
                        &applied.split,
                        this.market,
                    );
                    // Said for a split the tap had already restated for too: the venue that
                    // booked it holds its feed back until told.
                    restated.push((applied.instrument, applied.id.clone()));
                }
                let state = this.market.entry(event.instrument).or_default();
                // As `SimRunner` routes it.
                let observation = observe(state, event);
                Some(PaperMarketUpdate::Observation {
                    instrument: event.instrument,
                    observation,
                    restated,
                })
            }
            Some(reconnect::Event::Reconnecting(exchange)) => {
                Some(PaperMarketUpdate::Reconnecting(*exchange))
            }
            None => (!std::mem::replace(this.ended, true)).then_some(PaperMarketUpdate::Ended),
        };

        if let Some(update) = update {
            // An error means no venue is subscribed, which leaves nobody to tell.
            let _ = this.tx.send(update);
        }

        Poll::Ready(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

/// What a paper venue models beyond its
/// [`MockExecutionConfig`](rustrade_execution::client::mock::MockExecutionConfig), and how its
/// account stream is buffered.
///
/// Passed to [`ExecutionBuilder::add_paper`](crate::execution::builder::ExecutionBuilder::add_paper).
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct PaperOptions {
    /// What the venue models beyond its configuration, exactly as in a backtest: see
    /// [`SimVenueOptions`].
    pub venue: SimVenueOptions,
    /// How many account events the venue holds for its manager before the account stream lags and
    /// ends. Must be at least one.
    ///
    /// Defaults to [`DEFAULT_ACCOUNT_STREAM_CAPACITY`](Self::DEFAULT_ACCOUNT_STREAM_CAPACITY). An
    /// ended stream is reopened and the fills it lost are read back, so this bounds memory, not
    /// correctness.
    pub account_stream_capacity: usize,
    /// The checkpoint to restore the venue from, or `None` to start it from the configuration's
    /// `initial_state`. See [`with_checkpoint`](Self::with_checkpoint).
    pub checkpoint: Option<EngineCheckpoint>,
}

impl PaperOptions {
    /// The default [`account_stream_capacity`](Self::account_stream_capacity).
    pub const DEFAULT_ACCOUNT_STREAM_CAPACITY: usize = 4096;

    /// These options, with the venue modelling what `venue` adds to it.
    #[must_use]
    pub fn with_venue(mut self, venue: SimVenueOptions) -> Self {
        self.venue = venue;
        self
    }

    /// These options, holding `capacity` account events.
    #[must_use]
    pub fn with_account_stream_capacity(mut self, capacity: usize) -> Self {
        self.account_stream_capacity = capacity;
        self
    }

    /// These options, restoring the venue from `checkpoint`'s venue half, so it carries on where
    /// the venue that took it stopped, rather than starting from the configuration's
    /// `initial_state`.
    ///
    /// Restore the `Engine`'s half from the same checkpoint, with
    /// [`EngineStateBuilder::restored_checkpoint`](crate::engine::state::builder::EngineStateBuilder::restored_checkpoint),
    /// so the two agree. The venue is given the same configuration and [`venue`](Self::venue)
    /// models as before: the checkpoint holds state, not configuration. See
    /// [`SimulatedVenueSnapshot`](rustrade_execution::exchange::mock::venue::SimulatedVenueSnapshot)
    /// for what is restored and what happens to the time the process was down.
    #[must_use]
    pub fn with_checkpoint(mut self, checkpoint: EngineCheckpoint) -> Self {
        self.checkpoint = Some(checkpoint);
        self
    }
}

impl Default for PaperOptions {
    fn default() -> Self {
        Self {
            venue: SimVenueOptions::default(),
            account_stream_capacity: Self::DEFAULT_ACCOUNT_STREAM_CAPACITY,
            checkpoint: None,
        }
    }
}

/// A handle to a paper venue, for asking it what an account query on a live venue asks, outside
/// the `Engine`'s order flow.
///
/// [`ExecutionBuilder::build`](crate::execution::builder::ExecutionBuilder::build) returns one for
/// each venue [`add_paper`](crate::execution::builder::ExecutionBuilder::add_paper) added, in
/// [`ExecutionBuild::paper_venues`](crate::execution::builder::ExecutionBuild::paper_venues), which
/// [`Execution`](crate::execution::Execution) carries on. Cheap to clone; every clone asks the same
/// venue.
///
/// It places and cancels nothing: orders go through the `Engine`, which tracks them.
///
/// # Ordering
/// A query travels on the same request channel as the orders the venue's `ExecutionManager` sends
/// it, after the same latency, and is answered from the venue's state when it arrives. An order the
/// `Engine` sent just before the query may not have reached the manager's channel yet, so the
/// answer can predate it.
///
/// # Before and after the venue runs
/// The handle never keeps a venue running: it holds the venue's request channel weakly, so a
/// system shuts down as it would without it. A query sent before
/// [`ExecutionBuild::init`](crate::execution::builder::ExecutionBuild::init) starts the venue
/// waits for it. Once the venue's `ExecutionManager` and the venue have stopped, or if their build
/// was dropped without being started, a query fails with [`ConnectivityError::ExchangeOffline`].
#[derive(Clone)]
pub struct PaperVenue {
    exchange: ExchangeId,
    request_tx: mpsc::WeakUnboundedSender<MockExchangeRequest>,
    clock: MockExchangeClock,
    listed: Arc<ExecutionInstrumentMap>,
    /// Tells the tap of each split the venue applied.
    splits_tx: mpsc::UnboundedSender<Arc<AppliedSplit>>,
    /// Tells the venue's own feed of the same splits: see [`BookedSplits`].
    booked_tx: mpsc::UnboundedSender<Arc<AppliedSplit>>,
}

impl PaperVenue {
    pub(crate) fn new(
        exchange: ExchangeId,
        request_tx: &mpsc::UnboundedSender<MockExchangeRequest>,
        clock: MockExchangeClock,
        listed: Arc<ExecutionInstrumentMap>,
        feed: &PaperMarketFeed,
        booked_tx: mpsc::UnboundedSender<Arc<AppliedSplit>>,
    ) -> Self {
        Self {
            exchange,
            request_tx: request_tx.downgrade(),
            clock,
            listed,
            splits_tx: feed.splits_tx.clone(),
            booked_tx,
        }
    }

    /// The exchange the venue is added for.
    pub fn exchange(&self) -> ExchangeId {
        self.exchange
    }

    /// How much the paper account can borrow now for an order on `instrument` on `side`, as
    /// [`BorrowCapacityClient::fetch_borrow_capacity`](rustrade_execution::client::BorrowCapacityClient::fetch_borrow_capacity)
    /// asks a live margin venue.
    ///
    /// Answered by the simulated venue from its own ledger, its lending rules and the market it has
    /// observed, as
    /// [`SimulatedVenue::borrow_capacity`](rustrade_execution::exchange::mock::SimulatedVenue::borrow_capacity)
    /// is in a backtest; see there for when it answers `None` or an error. **Advisory**, as on a
    /// live venue: nothing is reserved, so an order sized to it can still be refused.
    ///
    /// # Errors
    /// As [`request_borrow_capacity`] says. A venue configured without spot margin lends against no
    /// instrument, so answers
    /// [`ApiError::InstrumentInvalid`](rustrade_execution::error::ApiError::InstrumentInvalid) for
    /// every one.
    pub async fn fetch_borrow_capacity(
        &self,
        instrument: &InstrumentNameExchange,
        side: Side,
    ) -> Result<BorrowCapacity, UnindexedClientError> {
        let Some(request_tx) = self.request_tx.upgrade() else {
            return Err(UnindexedClientError::Connectivity(
                ConnectivityError::ExchangeOffline(self.exchange),
            ));
        };
        request_borrow_capacity(&request_tx, self.exchange, (self.clock)(), instrument, side).await
    }

    /// Sends `instruction` for the long the paper account holds in the option `instrument`, as
    /// [`OptionExerciseClient::instruct_exercise`](rustrade_execution::client::OptionExerciseClient::instruct_exercise)
    /// sends it to a live venue.
    ///
    /// Taken and honoured at expiry by the simulated venue, as
    /// [`SimulatedVenue::instruct_exercise`](rustrade_execution::exchange::mock::SimulatedVenue::instruct_exercise)
    /// is in a backtest; see there for what it refuses and what a later trade does to an
    /// instruction. The venue takes it when the request reaches it, ordered as a query is (see
    /// `# Ordering` on this type), whether or not this call is still awaited.
    ///
    /// # Errors
    /// As [`request_exercise_instruction`] says.
    pub async fn instruct_exercise(
        &self,
        instrument: &InstrumentNameExchange,
        instruction: ExerciseInstruction,
    ) -> Result<ExerciseAck, UnindexedClientError> {
        let Some(request_tx) = self.request_tx.upgrade() else {
            return Err(UnindexedClientError::Connectivity(
                ConnectivityError::ExchangeOffline(self.exchange),
            ));
        };
        request_exercise_instruction(
            &request_tx,
            self.exchange,
            (self.clock)(),
            instrument,
            instruction,
        )
        .await
    }
}

impl PaperVenue {
    /// Asks the venue for a checkpoint: it sends its state on its account stream, after every
    /// account event it sent before, and the `Engine` answers it with an
    /// [`EngineOutput::Checkpoint`](crate::engine::EngineOutput::Checkpoint) holding that state and
    /// the engine's positions and applied corporate actions at the same point. Keep that output to
    /// restore from, with [`PaperOptions::with_checkpoint`].
    ///
    /// Returns the checkpoint's [`id`](EngineCheckpoint::id) once the venue has sent it, so the
    /// output answering this call can be told from an earlier one. When the venue takes it is
    /// ordered as a query is: see `# Ordering` on this type.
    ///
    /// Sent is not processed. If the venue's account stream ends or lags before the checkpoint
    /// reaches the `Engine`, as it does when the manager reopens the stream, no output answers
    /// it: ask again once the stream is back. The engine's audit shows the stream ending before
    /// any checkpoint output, and a caller waiting for one keeps its own deadline too.
    ///
    /// The checkpoint is taken once the request reaches the venue, whether or not this call is
    /// still awaited: a call dropped by a timeout or a `select!` can still be answered by an
    /// output, with an id the caller never learned.
    ///
    /// A checkpoint copies the venue's whole account, including every trade and ended order of
    /// the run, which grow with it, so it costs more the longer the venue has run. The venue
    /// handles nothing else while it copies.
    ///
    /// # Errors
    /// [`ConnectivityError::ExchangeOffline`] once the venue has stopped, as for
    /// [`fetch_borrow_capacity`](Self::fetch_borrow_capacity).
    pub async fn checkpoint(&self) -> Result<u64, UnindexedClientError> {
        let Some(request_tx) = self.request_tx.upgrade() else {
            return Err(UnindexedClientError::Connectivity(
                ConnectivityError::ExchangeOffline(self.exchange),
            ));
        };
        request_checkpoint(&request_tx, self.exchange, (self.clock)()).await
    }

    /// Asks the venue to apply the corporate action `id` of `kind` to `instrument`, rounding a
    /// share count it leaves fractional as `policy` says, as the venue that lists it would: see
    /// [`SimulatedVenue::apply_corporate_action`](rustrade_execution::exchange::mock::SimulatedVenue::apply_corporate_action)
    /// for what a stock split does to it, and what it does not do yet.
    ///
    /// **The venue tells the `Engine`.** It puts the action on its account stream as it applies it,
    /// after the fills and order reports from before it and ahead of what it causes, and the
    /// `Engine` applies the action from there
    /// ([`AccountEventKind::CorporateAction`](rustrade_execution::AccountEventKind::CorporateAction)).
    /// So this call is all a caller makes: do not also feed the `Engine` an
    /// [`EngineEvent::CorporateAction`](crate::EngineEvent::CorporateAction). The `Engine` skips
    /// one it already has under the `id`, but one that reaches it before the venue's reports from
    /// before the split puts those on the wrong scale. Waiting for this call's answer does not rule
    /// that out, as the answer does not travel on the account stream.
    ///
    /// Nor does the venue's answer to an order request: one made just before the split can reach
    /// the `Engine` after it, and one made just after can reach it before. See "After a split" on
    /// [`TrackedOrder`](crate::engine::state::order::TrackedOrder).
    ///
    /// Call this when the action takes effect. The venue applies it when the request reaches it,
    /// ordered as a query is (see `# Ordering` on this type), and stamps what it causes then. The
    /// action and what it causes go on its account stream before this call answers with what it
    /// did. On [`Refused`](rustrade_execution::exchange::mock::CorporateActionResponse::Refused)
    /// it changed nothing and told the `Engine` nothing. A backtest ends the run on a refusal the
    /// `Engine` would not share.
    ///
    /// **If the account stream loses it,** the `Engine` stays on the old scale, and nothing says
    /// so: a stream that lags is opened again with a snapshot, which does not say a split was
    /// applied, and a venue reports no position in an equity for the `Engine` to compare. So make
    /// this call again for each action it may have lost, **with the same arguments**, once the
    /// `Engine` has the first account snapshot after an
    /// [`AccountStreamEvent::Reconnecting`](crate::execution::AccountStreamEvent). Before that
    /// snapshot the new stream may not be open, and the announcement would be lost too. The venue
    /// changes nothing, answers `AlreadyApplied`, and announces the action again with a report of
    /// each open order it concerns. An `Engine` that has it skips it. Do so before trading on, as
    /// an `Engine` that lost it rescales the fills it was told of since the split with the rest.
    ///
    /// Undo a split with a [`CorporateActionKind::UndoStockSplit`], in the same way.
    /// `effective_time` is not used then, as the split's own is on record. An `Engine` holding
    /// several positions in one instrument can part from the venue at a split: see the known
    /// limitation on [`SimRunner`](crate::execution::sim::SimRunner).
    ///
    /// # The market after a split
    /// `effective_time` is the first instant the instrument trades at the new scale, for the
    /// venue's feed and the `Engine` alike. As the venue applies a split, the tap feeding it
    /// restates what it holds from before `effective_time` for the instrument and for each option
    /// the split adjusts, with [`VenueMarketUpdate::apply_split`], and puts it back with
    /// [`VenueMarketUpdate::undo_split`] when the split is undone. So from the instrument's next
    /// market event the venue prices it as the `Engine` does, and until then it trades nothing on
    /// it. An event of one of them that the tap was taking in as the venue booked the split may
    /// show the old scale, so the venue skips it, with a warning. A trading state it reported
    /// reaches the venue with the next event. A price band or a reference price does not, as its
    /// scale is unknown.
    ///
    /// - **A late call:** the venue itself restates the market it was last given whatever its age,
    ///   so in a call made after the first price at the new scale it divides that price too. Until
    ///   the next market event, the divided price values what the account holds, and under
    ///   [`SplitRoundingPolicy::Floor`] it prices the cash in lieu. The prices the venue keeps to
    ///   work out a reference price and a borrow value are divided the same way, and count until
    ///   they are too old to.
    /// - **Several venues on one feed:** give each the split under one `id`, and at the same time.
    ///   The tap restates its market once for an `id` on an instrument, when the first venue
    ///   applies it, and every venue is given that market from then on.
    ///
    /// # Errors
    /// [`ConnectivityError::ExchangeOffline`] once the venue has stopped, as for
    /// [`fetch_borrow_capacity`](Self::fetch_borrow_capacity).
    pub async fn apply_corporate_action(
        &self,
        id: SmolStr,
        instrument: InstrumentNameExchange,
        kind: CorporateActionKind,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) -> Result<CorporateActionResponse, UnindexedClientError> {
        let Some(request_tx) = self.request_tx.upgrade() else {
            return Err(UnindexedClientError::Connectivity(
                ConnectivityError::ExchangeOffline(self.exchange),
            ));
        };

        // `None` for a name the venue does not list, which it refuses, and for no split.
        let on_applied = self
            .listed
            .find_instrument_index(&instrument)
            .ok()
            .and_then(|index| {
                let split = FoldSplit::new(&self.listed, index, &kind, effective_time)?;
                let (splits_tx, booked_tx) = (self.splits_tx.clone(), self.booked_tx.clone());
                let applied = Arc::new(AppliedSplit {
                    id: id.clone(),
                    instrument: index,
                    split,
                });
                Some(OnApplied::new(move || {
                    // An error means the venue's feed or the tap is gone, and its market with it.
                    let _ = booked_tx.send(Arc::clone(&applied));
                    let _ = splits_tx.send(applied);
                }))
            });

        request_corporate_action(
            &request_tx,
            self.exchange,
            (self.clock)(),
            VenueCorporateAction::new(id, instrument, kind, policy, effective_time),
            on_applied,
        )
        .await
    }
}

impl std::fmt::Debug for PaperVenue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The clock is a closure, which has no `Debug`.
        f.debug_struct("PaperVenue")
            .field("exchange", &self.exchange)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::{
        engine::state::instrument::data::InstrumentDataState, execution::builder::paper_market,
    };
    use futures::{FutureExt, StreamExt};
    use rust_decimal_macros::dec;
    use rustrade_data::{
        event::{DataKind, MarketEvent},
        subscription::trade::PublicTrade,
    };
    use rustrade_execution::{
        exchange::mock::{MarketFeedEvent, request::MockExchangeRequestKind},
        map::generate_execution_instrument_map,
        market::{MarketSnapshot, MarketTrade},
    };
    use rustrade_instrument::{
        corporate_action::SplitRatio, index::IndexedInstruments, test_utils::instrument,
    };

    fn trade(
        instrument: usize,
        price: rust_decimal::Decimal,
    ) -> MarketStreamEvent<InstrumentIndex, DataKind> {
        let time = Timestamp::from_second(1_700_000_000).unwrap();
        reconnect::Event::Item(MarketEvent {
            time_exchange: time,
            time_received: time,
            exchange: ExchangeId::BinanceSpot,
            instrument: InstrumentIndex(instrument),
            kind: DataKind::Trade(PublicTrade {
                id: "1".into(),
                price,
                amount: dec!(1),
                side: None,
            }),
        })
    }

    /// The tap yields what it wraps unchanged, sends each instrument's folded market, passes a
    /// reconnection on with its exchange, and says when the stream ends.
    #[tokio::test]
    async fn the_tap_passes_events_through_and_sends_each_instruments_market() {
        let events = vec![
            trade(0, dec!(100)),
            reconnect::Event::Reconnecting(ExchangeId::BinanceSpot),
            trade(1, dec!(7)),
        ];
        let (tap, feed) = PaperMarketFeed::tap(futures::stream::iter(events.clone()));
        let mut updates = feed.subscribe();

        assert_eq!(tap.collect::<Vec<_>>().await, events);

        let traded = |instrument, price| PaperMarketUpdate::Observation {
            instrument: InstrumentIndex(instrument),
            observation: MarketObservation::new(MarketSnapshot {
                best_bid: None,
                best_ask: None,
                last_price: Some(price),
            })
            .with_trade(Some(MarketTrade::new(price).with_size(Some(dec!(1)))))
            .with_as_of(Some(Timestamp::from_second(1_700_000_000).unwrap())),
            restated: Vec::new(),
        };
        let mut sent = Vec::new();
        while let Ok(update) = updates.try_recv() {
            sent.push(update);
        }
        assert_eq!(
            sent,
            [
                traded(0, dec!(100)),
                PaperMarketUpdate::Reconnecting(ExchangeId::BinanceSpot),
                traded(1, dec!(7)),
                PaperMarketUpdate::Ended,
            ]
        );
    }

    /// A 2-for-1 split `id` of the first instrument, applied to every price from before it.
    fn split_of(listed: &ExecutionInstrumentMap, id: &str) -> Arc<AppliedSplit> {
        let instrument = InstrumentIndex(0);
        let kind = CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        };
        Arc::new(AppliedSplit {
            id: id.into(),
            instrument,
            split: FoldSplit::new(listed, instrument, &kind, Timestamp::MAX).unwrap(),
        })
    }

    /// A split two venues on one feed report restates the tap's market once, and a split under
    /// another id again.
    #[test]
    fn a_split_restates_the_tap_s_market_once_for_each_id() {
        let price = |market: &mut PaperMarketTap<_, DataKind>| {
            let next = market.next().now_or_never().flatten();
            assert!(next.is_some(), "the stream has an event ready");
            market.market[&InstrumentIndex(0)].price()
        };
        let events = (0..3).map(|_| trade(1, dec!(7)));
        let stream = futures::stream::iter(std::iter::once(trade(0, dec!(100))).chain(events));
        let (mut tap, feed) = PaperMarketFeed::tap(stream);
        let instruments = IndexedInstruments::new([
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::BinanceSpot, "eth", "usdt"),
        ]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let applied = |id| split_of(&listed, id);

        assert_eq!(price(&mut tap), Some(dec!(100)));
        feed.splits_tx.send(applied("split")).unwrap();
        feed.splits_tx.send(applied("split")).unwrap();
        assert_eq!(price(&mut tap), Some(dec!(50)));
        feed.splits_tx.send(applied("split")).unwrap();
        assert_eq!(price(&mut tap), Some(dec!(50)));
        feed.splits_tx.send(applied("next split")).unwrap();
        assert_eq!(price(&mut tap), Some(dec!(25)));
    }

    /// An undo takes the tap's market back once, and one of a split the tap never restated for, as
    /// after a restart, changes nothing.
    #[test]
    fn an_undone_split_takes_the_tap_s_market_back_once() {
        let events = (0..4).map(|_| trade(1, dec!(7)));
        let stream = futures::stream::iter(std::iter::once(trade(0, dec!(100))).chain(events));
        let (mut tap, feed) = PaperMarketFeed::tap(stream);
        let instruments =
            IndexedInstruments::new([instrument(ExchangeId::BinanceSpot, "btc", "usdt")]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let undo = |id: &str, undone: &str| {
            let instrument = InstrumentIndex(0);
            let kind = CorporateActionKind::UndoStockSplit { id: undone.into() };
            Arc::new(AppliedSplit {
                id: id.into(),
                instrument,
                split: FoldSplit::new(&listed, instrument, &kind, Timestamp::MIN).unwrap(),
            })
        };
        let mut price_after = |applied: Vec<Arc<AppliedSplit>>| {
            for applied in applied {
                feed.splits_tx.send(applied).unwrap();
            }
            assert!(tap.next().now_or_never().flatten().is_some());
            tap.market[&InstrumentIndex(0)].price()
        };

        assert_eq!(price_after(vec![]), Some(dec!(100)));
        assert_eq!(
            price_after(vec![split_of(&listed, "split")]),
            Some(dec!(50))
        );
        assert_eq!(price_after(vec![undo("other", "unknown")]), Some(dec!(50)));
        let undone = undo("undo", "split");
        assert_eq!(
            price_after(vec![Arc::clone(&undone), undone]),
            Some(dec!(100))
        );
        assert_eq!(price_after(vec![undo("undo", "split")]), Some(dec!(100)));
    }

    /// The tap can be taking in an event at the old scale while the venue books a split, so the
    /// observation reaches the venue after it. The venue's feed holds it back, and goes on from
    /// the first event the tap takes in once it has restated its market, even one of an instrument
    /// the venue does not trade. Another instrument's observations pass.
    #[test]
    fn an_event_taken_in_as_the_venue_books_a_split_is_held_back_from_it() {
        let events = [
            trade(0, dec!(100)),
            trade(0, dec!(101)),
            trade(1, dec!(7)),
            trade(2, dec!(3)),
            trade(0, dec!(51)),
        ];
        let (mut tap, feed) = PaperMarketFeed::tap(futures::stream::iter(events));
        let instruments = IndexedInstruments::new([
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::BinanceSpot, "eth", "usdt"),
            instrument(ExchangeId::Kraken, "btc", "usdt"),
        ]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let applied = split_of(&listed, "split");
        let (booked_tx, booked) = BookedSplits::new(&feed);
        let mut market = paper_market(Arc::new(listed), &feed, booked);
        let mut take_in = || assert!(tap.next().now_or_never().flatten().is_some());
        let mut seen = || match market.next().now_or_never().flatten()? {
            MarketFeedEvent::Observation {
                instrument,
                observation,
            } => Some((instrument.to_string(), observation.snapshot.last_price)),
            other => panic!("expected an observation, got {other:?}"),
        };

        take_in();
        assert_eq!(seen(), Some(("btc_usdt".into(), Some(dec!(100)))));
        take_in();
        booked_tx.send(Arc::clone(&applied)).unwrap();
        assert_eq!(seen(), None, "it shows the price from before the split");
        take_in();
        assert_eq!(seen(), Some(("eth_usdt".into(), Some(dec!(7)))));

        feed.splits_tx.send(applied).unwrap();
        take_in();
        assert_eq!(seen(), None, "the venue does not trade it");
        take_in();
        // All the trades have one time, so the tap keeps the first, restated.
        assert_eq!(seen(), Some(("btc_usdt".into(), Some(dec!(50)))));
    }

    /// A split sent through the handle reaches the tap and the venue's own feed as the venue
    /// applies it, and neither before.
    #[test]
    fn a_split_the_venue_applies_reaches_the_tap_and_the_venue_s_feed() {
        let instruments =
            IndexedInstruments::new([instrument(ExchangeId::BinanceSpot, "btc", "usdt")]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let (mut tap, feed) =
            PaperMarketFeed::tap::<_, DataKind>(futures::stream::iter(vec![trade(0, dec!(1))]));
        let (booked_tx, mut booked) = BookedSplits::new(&feed);
        let (request_tx, mut request_rx) = mpsc::unbounded_channel();
        let clock: MockExchangeClock = Arc::new(|| Timestamp::MIN);
        let venue = PaperVenue::new(
            ExchangeId::BinanceSpot,
            &request_tx,
            clock,
            Arc::new(listed),
            &feed,
            booked_tx,
        );
        let kind = CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(dec!(2)).unwrap(),
        };

        let answer = venue
            .apply_corporate_action(
                "split".into(),
                InstrumentNameExchange::new("btc_usdt"),
                kind,
                SplitRoundingPolicy::Fractional,
                Timestamp::MAX,
            )
            .now_or_never();
        assert!(answer.is_none(), "the venue has not answered");
        let MockExchangeRequestKind::CorporateAction {
            on_applied: Some(on_applied),
            ..
        } = request_rx.try_recv().unwrap().kind
        else {
            panic!("the request carries the hook");
        };
        let priced = || MarketObservation::new(MarketSnapshot::from_last_price(Some(dec!(1))));
        assert!(booked.let_through(InstrumentIndex(0), priced()).is_some());
        assert!(tap.splits_rx.try_recv().is_err());

        on_applied.call();

        assert!(booked.let_through(InstrumentIndex(0), priced()).is_none());
        assert_eq!(tap.splits_rx.try_recv().unwrap().id, "split");
    }

    /// The venue's feed goes on once the tap has restated its market for the very split it waits
    /// for. The last trading state held back meanwhile reaches the venue with the next observation,
    /// unless that one reports a newer one.
    #[test]
    fn a_booked_split_is_awaited_until_the_tap_has_restated_it() {
        use VenueTradingState::{Halted, Trading};

        let btc = InstrumentIndex(0);
        let instruments =
            IndexedInstruments::new([instrument(ExchangeId::BinanceSpot, "btc", "usdt")]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let (_tap, feed) =
            PaperMarketFeed::tap::<_, DataKind>(futures::stream::iter(vec![trade(0, dec!(1))]));
        let (booked_tx, mut booked) = BookedSplits::new(&feed);
        let reporting =
            |state| MarketObservation::new(MarketSnapshot::default()).with_trading(state);

        for (id, held_back, next, seen) in [
            ("first", [Some(Halted), None], None, Some(Halted)),
            ("second", [Some(Halted), None], Some(Trading), Some(Trading)),
            ("third", [Some(Halted), Some(Trading)], None, Some(Trading)),
        ] {
            booked_tx.send(split_of(&listed, id)).unwrap();
            booked.restated(btc, &"other".into());
            booked.restated(InstrumentIndex(1), &id.into());
            for held in held_back {
                assert_eq!(booked.let_through(btc, reporting(held)), None);
            }

            booked.restated(btc, &id.into());
            let passed = booked.let_through(btc, reporting(next));
            assert_eq!(passed, Some(reporting(seen)), "{id}");
            let after = booked.let_through(btc, reporting(None));
            assert_eq!(after, Some(reporting(None)), "{id}: reported once");
        }
    }

    /// A venue that falls behind can miss the observation saying that the tap has restated its
    /// market. It then goes on holding back what it reads, and asks the tap to say so again, which
    /// it hears however few updates the feed holds.
    #[test]
    fn a_venue_that_missed_the_restatement_hears_of_it_again() {
        let instruments =
            IndexedInstruments::new([instrument(ExchangeId::BinanceSpot, "btc", "usdt")]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let listed = Arc::new(listed);
        for capacity in [1, 2] {
            let events = (0..5).map(|_| trade(0, dec!(100)));
            let (mut tap, feed) =
                PaperMarketFeed::tap_with_capacity(futures::stream::iter(events), capacity);
            let mut take_in = || assert!(tap.next().now_or_never().flatten().is_some());
            let applied = split_of(&listed, "split");
            let (booked_tx, booked) = BookedSplits::new(&feed);
            let mut market = paper_market(Arc::clone(&listed), &feed, booked);

            take_in();
            assert!(market.next().now_or_never().flatten().is_some());
            booked_tx.send(Arc::clone(&applied)).unwrap();
            feed.splits_tx.send(applied).unwrap();
            for _ in 0..3 {
                take_in();
            }
            // The first of the three says so, and is gone.
            let missed = market.next().now_or_never().flatten();
            let lagged = MarketFeedEvent::Lagged {
                missed: 3 - capacity as u64,
            };
            assert_eq!(missed, Some(lagged), "capacity {capacity}");
            assert_eq!(market.next().now_or_never(), None, "capacity {capacity}");

            take_in();
            let Some(Some(MarketFeedEvent::Observation { observation, .. })) =
                market.next().now_or_never()
            else {
                panic!("the tap has said it again, with capacity {capacity}");
            };
            assert_eq!(observation.snapshot.last_price, Some(dec!(50)));
        }
    }

    /// The end of the stream is sent once, however often the tap is polled after it.
    #[tokio::test]
    async fn the_tap_sends_the_end_of_its_stream_once() {
        let (mut tap, feed) = PaperMarketFeed::tap(futures::stream::iter(vec![trade(0, dec!(1))]));
        let mut updates = feed.subscribe();

        assert!(tap.next().await.is_some());
        assert!(tap.next().await.is_none());
        assert!(tap.next().await.is_none());

        assert!(matches!(
            updates.try_recv(),
            Ok(PaperMarketUpdate::Observation { .. })
        ));
        assert_eq!(updates.try_recv(), Ok(PaperMarketUpdate::Ended));
        assert!(updates.try_recv().is_err(), "the end is sent once");
    }

    /// A trading status the feed reports reaches the paper venues on the observation the tap
    /// sends, so they halt as a simulated venue would.
    #[tokio::test]
    async fn the_tap_sends_the_trading_state_a_status_reports() {
        use rustrade_data::subscription::trading_status::{TradingState, TradingStatus};
        use rustrade_execution::market::VenueTradingState;

        let time = Timestamp::from_second(1_700_000_000).unwrap();
        let halted = reconnect::Event::Item(MarketEvent {
            time_exchange: time,
            time_received: time,
            exchange: ExchangeId::BinanceSpot,
            instrument: InstrumentIndex(0),
            kind: DataKind::TradingStatus(TradingStatus::new(TradingState::Halted)),
        });
        let (tap, feed) =
            PaperMarketFeed::tap(futures::stream::iter(vec![trade(0, dec!(100)), halted]));
        let mut updates = feed.subscribe();
        tap.collect::<Vec<_>>().await;

        let mut trading = Vec::new();
        while let Ok(PaperMarketUpdate::Observation { observation, .. }) = updates.try_recv() {
            trading.push(observation.trading);
        }
        assert_eq!(trading, [None, Some(VenueTradingState::Halted)]);
    }

    /// A price band the feed reports reaches the paper venues on the observation the tap sends,
    /// so they trade within it as a simulated venue would.
    #[tokio::test]
    async fn the_tap_sends_the_price_band_a_band_event_reports() {
        use rustrade_data::subscription::price_band::PriceBand;
        use rustrade_execution::market::VenuePriceBand;

        let time = Timestamp::from_second(1_700_000_000).unwrap();
        let band = reconnect::Event::Item(MarketEvent {
            time_exchange: time,
            time_received: time,
            exchange: ExchangeId::BinanceSpot,
            instrument: InstrumentIndex(0),
            kind: DataKind::PriceBand(PriceBand::new(Some(dec!(105)), Some(dec!(95)))),
        });
        let (tap, feed) =
            PaperMarketFeed::tap(futures::stream::iter(vec![trade(0, dec!(100)), band]));
        let mut updates = feed.subscribe();
        tap.collect::<Vec<_>>().await;

        let mut bands = Vec::new();
        while let Ok(PaperMarketUpdate::Observation { observation, .. }) = updates.try_recv() {
            bands.push(observation.band);
        }
        assert_eq!(
            bands,
            [
                None,
                Some(VenuePriceBand::new(Some(dec!(105)), Some(dec!(95))))
            ]
        );
    }

    #[test]
    fn a_tap_reports_the_size_of_the_stream_it_wraps_and_names_itself() {
        let (tap, _feed) = PaperMarketFeed::tap(futures::stream::iter(vec![
            trade(0, dec!(1)),
            trade(0, dec!(2)),
            trade(0, dec!(3)),
        ]));
        assert_eq!(tap.size_hint(), (3, Some(3)));
        assert!(format!("{tap:?}").contains("PaperMarketTap"));
    }

    /// A venue handle's `Debug` names its exchange, and leaves out the clock, which has none.
    #[test]
    fn a_paper_venue_debugs_as_its_exchange() {
        let (request_tx, _request_rx) = tokio::sync::mpsc::unbounded_channel();
        let clock: MockExchangeClock = std::sync::Arc::new(|| Timestamp::from_second(0).unwrap());
        let instruments =
            IndexedInstruments::new([instrument(ExchangeId::BinanceSpot, "btc", "usdt")]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::BinanceSpot).unwrap();
        let (_tap, feed) =
            PaperMarketFeed::tap::<_, DataKind>(futures::stream::iter(vec![trade(0, dec!(1))]));
        let venue = PaperVenue::new(
            ExchangeId::BinanceSpot,
            &request_tx,
            clock,
            Arc::new(listed),
            &feed,
            BookedSplits::new(&feed).0,
        );

        assert_eq!(
            format!("{venue:?}"),
            "PaperVenue { exchange: BinanceSpot, .. }"
        );
    }
}
