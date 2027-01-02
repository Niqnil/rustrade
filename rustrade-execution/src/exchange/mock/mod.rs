use crate::{
    AccountEventKind, UnindexedAccountEvent,
    client::mock::{MockExecutionConfig, VenueLatency},
    error::StreamTerminationReason,
    exchange::mock::{
        request::{MockExchangeRequest, MockExchangeRequestKind},
        venue::VenueRegime,
    },
    market::MarketObservation,
};
use fnv::FnvHashMap;
use futures::stream::BoxStream;
use jiff::{SignedDuration, Timestamp};
use rustrade_instrument::{
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    instrument::{Instrument, name::InstrumentNameExchange},
};
use std::{collections::VecDeque, fmt::Debug, sync::Arc, time::Duration};

/// The longest the market-driven loop sleeps for a venue deadline in one go, well inside the
/// longest a tokio timer can wait. A deadline beyond it is waited for in steps.
const MAX_DEADLINE_WAIT: Duration = Duration::from_secs(86_400);
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use tracing::{error, info, warn};

pub mod account;
pub mod orders;
pub mod request;
pub mod venue;

pub use venue::{
    AmendOutcome, CancelOutcome, CorporateActionOutcome, CorporateActionRefusal,
    CorporateActionResponse, ExternalChange, MarketHistoryError, OpenOutcome, SimulatedVenue,
    VenueInstrumentMarket, VenueOutcome,
};

/// The clock a [`market-driven`](MockExchange::new_market_driven) [`MockExchange`] stamps
/// everything with.
pub type MockExchangeClock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// One input from the market feed of a [`market-driven`](MockExchange::new_market_driven)
/// [`MockExchange`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[expect(
    clippy::large_enum_variant,
    reason = "`Observation` is the variant nearly every event is, one per market tick, and the \
              small ones are rare: boxing it would allocate on every tick to shrink them"
)]
pub enum MarketFeedEvent {
    /// The market of `instrument` as it now stands. See [`SimulatedVenue::apply_market`].
    Observation {
        instrument: InstrumentNameExchange,
        observation: MarketObservation,
    },
    /// The feed stopped delivering `instruments`, because the stream carrying them is reconnecting
    /// or has ended. Each is marked with [`SimulatedVenue::mark_market_stale`] until its next
    /// fresh observation.
    Stale {
        instruments: Vec<InstrumentNameExchange>,
    },
    /// The feed fell behind and dropped `missed` observations before this point.
    ///
    /// The venue never sees what they showed, so a price that crossed a resting order only in one
    /// of them filled nothing. See [`MockExchange::new_market_driven`] for what the driver does.
    Lagged { missed: u64 },
}

/// Asynchronous driver for a [`SimulatedVenue`]: channels, simulated latency, emission ordering.
///
/// It owns no ledger and prices nothing. What the venue models, what it rejects and what it leaves
/// unaccounted for are documented on [`SimulatedVenue`]; this type decides only *when* the venue's
/// output reaches a client.
///
/// It drives a venue in one of two [`VenueRegime`]s:
/// - [`new`](Self::new): request-priced, for a backtest that sends one request at a time. A
///   market order is priced from the snapshot its request carries, and nothing can rest.
/// - [`new_market_driven`](Self::new_market_driven): fed a live market, for paper trading. Limit
///   orders rest and fill as the market crosses them, as in a backtest of the same venue.
///
/// # Ordering
/// Everything the venue produces — account events and every response, fetches included — is queued
/// in the order the venue produced it and drained by a single task, so emission order equals
/// booking order. A response is emitted after the account events produced before it, so a client
/// holding a response has already been sent every event the venue booked ahead of it. Closing
/// `request_rx` closes that queue in turn, and [`run`](Self::run) returns only once it has drained.
pub struct MockExchange {
    /// The venue's state machine. Ledger, pricing and ordering obligations live here.
    pub venue: SimulatedVenue,
    /// Simulated delays to and from the venue. Transport policy, so it lives on the driver, not
    /// the venue. Private so that every leg stays within
    /// [`MAX_LATENCY_LEG`](Self::MAX_LATENCY_LEG), as the constructors check.
    latency: VenueLatency,
    pub request_rx: mpsc::UnboundedReceiver<MockExchangeRequest>,
    pub event_tx: broadcast::Sender<UnindexedAccountEvent>,
    /// The market feed and clock of a market-driven driver, `None` for a request-priced one.
    market: Option<MarketDrive>,
}

/// Manual because the market feed is a boxed stream, which has no `Debug`.
impl Debug for MockExchange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockExchange")
            .field("venue", &self.venue)
            .field("latency", &self.latency)
            .field("request_rx", &self.request_rx)
            .field("event_tx", &self.event_tx)
            .field("market_driven", &self.market.is_some())
            .finish()
    }
}

/// Panics if a leg of `latency` is longer than [`MockExchange::MAX_LATENCY_LEG`].
fn assert_latency_fits(latency: VenueLatency) {
    assert!(
        MockExchange::latency_fits(latency),
        "MockExchange given a latency leg longer than {:?}: {latency:?}",
        MockExchange::MAX_LATENCY_LEG
    );
}

/// What a market-driven driver reads besides its requests.
struct MarketDrive {
    feed: BoxStream<'static, MarketFeedEvent>,
    clock: MockExchangeClock,
}

impl MockExchange {
    /// The longest latency leg a driver accepts: a day, far beyond any venue's latency and well
    /// inside the longest a tokio timer can wait. A longer leg is a configuration error, which
    /// [`latency_fits`](Self::latency_fits) lets a caller report before building a driver.
    pub const MAX_LATENCY_LEG: Duration = Duration::from_secs(86_400);

    /// Whether both legs of `latency` are within [`MAX_LATENCY_LEG`](Self::MAX_LATENCY_LEG). The
    /// constructors panic when they are not.
    pub fn latency_fits(latency: VenueLatency) -> bool {
        latency.to_venue <= Self::MAX_LATENCY_LEG && latency.from_venue <= Self::MAX_LATENCY_LEG
    }

    /// The delays this driver applies to and from its venue, fixed when it was built.
    pub fn latency(&self) -> VenueLatency {
        self.latency
    }

    /// A request-priced driver, building its venue from `config` with [`SimulatedVenue::new`].
    ///
    /// Each request is booked when it is received, at its own `time_request` plus the `to_venue`
    /// leg of [`config.latency`](MockExecutionConfig::latency), and its output is emitted the
    /// whole round trip (`to_venue` plus `from_venue`) of real time later.
    ///
    /// # Panics
    /// If [`SimulatedVenue::try_new`] would refuse the configuration, or if a latency leg is
    /// longer than [`MAX_LATENCY_LEG`](Self::MAX_LATENCY_LEG).
    pub fn new(
        config: MockExecutionConfig,
        request_rx: mpsc::UnboundedReceiver<MockExchangeRequest>,
        event_tx: broadcast::Sender<UnindexedAccountEvent>,
        instruments: FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>>,
    ) -> Self {
        assert_latency_fits(config.latency);
        Self {
            venue: SimulatedVenue::new(&config, instruments),
            latency: config.latency,
            request_rx,
            event_tx,
            market: None,
        }
    }

    /// A driver that runs `venue` on a live market: `feed` supplies the market, and `clock` the
    /// time everything is stamped with.
    ///
    /// # Time
    /// The venue is stamped from `clock`, held so that it never moves backwards: an instant before
    /// the latest one already stamped is stamped with that latest one instead. A request's own
    /// `time_request` is not used. The clock is moved to `clock`'s instant when [`run`](Self::run)
    /// starts, so interest and holding costs accrue from then, and on each venue deadline (an
    /// order's expiry, a holding-cost or interest boundary) when it falls, whether or not anything
    /// else arrives.
    ///
    /// # Latency, as in a backtest of the same venue
    /// A request waits the `to_venue` leg of `latency` in real time before it is booked, against
    /// the market held at that moment, and its output is emitted `from_venue` after that. A fill
    /// the market causes on a resting order pays `from_venue` alone. A request is booked when its
    /// wait ends, whether or not the feed moves then.
    ///
    /// # Market input
    /// Each [`MarketFeedEvent::Observation`] is applied with [`SimulatedVenue::apply_market`] as it
    /// arrives, at the clock's instant, ahead of a request that is due at the same moment. Give
    /// each observation the instant the market itself was at, in [`MarketObservation::as_of`]:
    /// without it a bar is dated by its arrival, and can fill an order from a price that traded
    /// before the order was sent. An instrument the feed has not yet observed refuses a market
    /// order, while a limit order on it rests.
    ///
    /// Each instrument a [`MarketFeedEvent::Stale`] names is marked with
    /// [`SimulatedVenue::mark_market_stale`] at the clock's instant.
    ///
    /// When the feed reports [`MarketFeedEvent::Lagged`], the driver logs an error and emits a
    /// [`StreamTerminated`](crate::AccountEventKind::StreamTerminated) after everything queued
    /// before it, which ends the account stream of a [`MockExecution`](crate::client::mock::MockExecution)
    /// client. The venue keeps running, and nothing it booked is lost: a client that reopens the
    /// stream can read its fills back. What the dropped observations showed is lost, so a resting
    /// order may have missed a fill. Fill recovery cannot repair that.
    ///
    /// When the feed ends, the driver logs a warning, marks every instrument stale as above, and
    /// serves requests on the last market it saw. Deadlines keep falling.
    ///
    /// The feed is served ahead of requests, so while it has a backlog a request is read, and its
    /// wait for the venue begins, only after that backlog is applied. The latency above is a lower
    /// bound. The backlog is bounded by the feed's own buffer.
    ///
    /// # Panics
    /// If `venue` is not [`VenueRegime::MarketDriven`]: a request-priced venue does not price from
    /// the feed, so feeding it would change nothing. Also if a latency leg is longer than
    /// [`MAX_LATENCY_LEG`](Self::MAX_LATENCY_LEG).
    pub fn new_market_driven(
        venue: SimulatedVenue,
        latency: VenueLatency,
        request_rx: mpsc::UnboundedReceiver<MockExchangeRequest>,
        event_tx: broadcast::Sender<UnindexedAccountEvent>,
        feed: BoxStream<'static, MarketFeedEvent>,
        clock: MockExchangeClock,
    ) -> Self {
        assert_eq!(
            venue.regime(),
            VenueRegime::MarketDriven,
            "MockExchange::new_market_driven given a request-priced venue: build it with \
             SimulatedVenue::new_market_driven"
        );
        assert_latency_fits(latency);
        Self {
            venue,
            latency,
            request_rx,
            event_tx,
            market: Some(MarketDrive { feed, clock }),
        }
    }

    /// Serves requests until the request channel closes, then lets queued output finish.
    ///
    /// Venue output is not emitted inline: it is queued and drained by a single task, so that
    /// emission order equals booking order. Closing the request channel closes that queue in turn,
    /// and this method returns only once the queue has drained, so shutting the venue down cannot
    /// strand a fill the client is still waiting on. A market-driven driver first books the
    /// requests still waiting out their latency.
    pub async fn run(mut self) {
        let (emit_tx, emit_rx) = mpsc::unbounded_channel();
        let emitter = tokio::spawn(Self::emit_queued_output(
            emit_rx,
            self.event_tx.clone(),
            self.venue.exchange,
        ));

        match self.market.take() {
            None => {
                let emit = Emit::new(emit_tx, self.venue.exchange, self.latency.total());
                self.serve_request_priced(&emit).await;
            }
            Some(drive) => {
                let emit = Emit::new(emit_tx, self.venue.exchange, self.latency.from_venue);
                self.serve_market_driven(drive, &emit).await;
            }
        }

        // `emit` is dropped above, which closes the queue: let the emitter finish draining it. A
        // fill booked on the final request would otherwise be dropped with the task, which is
        // precisely the truncation the drain exists to prevent.
        if let Err(error) = emitter.await {
            error!(
                exchange = %self.venue.exchange,
                %error,
                "MockExchange emitter task did not shut down cleanly; queued fills may be lost"
            );
        }

        info!(exchange = %self.venue.exchange, "MockExchange shutting down");
    }

    /// The request-priced loop: each request is booked as soon as it is received.
    async fn serve_request_priced(&mut self, emit: &Emit) {
        while let Some(request) = self.request_rx.recv().await {
            // Advancing the clock can retire an order whose deadline has passed. Those events
            // answer no request, and are queued before this request's own output so that the
            // client sees the expiry before anything the request goes on to produce.
            let expiries = self.advance_venue_time(request.time_request);
            emit.queue(expiries, None);
            self.book(request.kind, emit);
        }
    }

    /// The market-driven loop: market observations, requests once their latency has passed, and
    /// the venue's own deadlines, in that order of priority at any one moment.
    ///
    /// Every branch is cancel-safe: receiving from a channel or a stream loses nothing when another
    /// branch wins, and both timers are rebuilt on each pass from state held outside them.
    async fn serve_market_driven(&mut self, drive: MarketDrive, emit: &Emit) {
        let MarketDrive { mut feed, clock } = drive;
        let mut clock = MonotonicClock::new(clock);
        let to_venue = self.latency.to_venue;
        let exchange = self.venue.exchange;

        // Requests waiting out their way to the venue. The latency is fixed, so they fall due in
        // the order they arrived.
        let mut arriving = VecDeque::<(tokio::time::Instant, MockExchangeRequestKind)>::new();
        let mut feed_open = true;
        let mut requests_open = true;
        // A deadline the venue still reports after being woken for it, which would otherwise wake
        // this loop without end. See where it is set.
        let mut stuck_deadline = None;

        let started = self.venue.advance_time(clock.now());
        emit.queue(started, None);

        while requests_open || !arriving.is_empty() {
            let arrives_at = arriving.front().map(|(at, _)| *at);
            let deadline = self
                .venue
                .next_deadline()
                .filter(|deadline| Some(*deadline) != stuck_deadline);
            // Whether the sleep for the deadline is cut short at the cap, so that waking from it
            // does not mean the deadline is due.
            let mut capped = false;
            let deadline_at = deadline.map(|deadline| {
                // Rebuilt on every pass, so it needs no state of its own and cannot drift.
                let wait = Duration::try_from(deadline - clock.peek()).unwrap_or(Duration::ZERO);
                capped = wait > MAX_DEADLINE_WAIT;
                tokio::time::Instant::now() + wait.min(MAX_DEADLINE_WAIT)
            });

            tokio::select! {
                biased;

                event = futures::StreamExt::next(&mut feed), if feed_open => match event {
                    Some(MarketFeedEvent::Observation { instrument, observation }) => {
                        let events = self.venue.apply_market(&instrument, observation, clock.now());
                        emit.queue(events, None);
                    }
                    Some(MarketFeedEvent::Stale { instruments }) => {
                        let now = clock.now();
                        for instrument in &instruments {
                            self.venue.mark_market_stale(instrument, now);
                        }
                    }
                    Some(MarketFeedEvent::Lagged { missed }) => {
                        error!(
                            %exchange,
                            missed,
                            "MockExchange market feed lagged: the venue missed market \
                             observations, so resting orders may have missed fills; ending the \
                             account stream"
                        );
                        emit.queue(
                            vec![UnindexedAccountEvent::stream_terminated(
                                exchange,
                                StreamTerminationReason::Error(format!(
                                    "mock exchange market feed lagged: {missed} observations missed"
                                )),
                            )],
                            None,
                        );
                    }
                    None => {
                        feed_open = false;
                        warn!(
                            %exchange,
                            "MockExchange market feed ended: serving requests on the last market \
                             seen, marked stale"
                        );
                        let now = clock.now();
                        let instruments =
                            self.venue.instruments().keys().cloned().collect::<Vec<_>>();
                        for instrument in &instruments {
                            self.venue.mark_market_stale(instrument, now);
                        }
                    }
                },

                () = sleep_until(arrives_at), if arrives_at.is_some() => {
                    if let Some((_, kind)) = arriving.pop_front() {
                        let expiries = self.venue.advance_time(clock.now());
                        emit.queue(expiries, None);
                        self.book(kind, emit);
                    }
                },

                request = self.request_rx.recv(), if requests_open => match request {
                    Some(request) => {
                        arriving.push_back((tokio::time::Instant::now() + to_venue, request.kind));
                    }
                    None => requests_open = false,
                },

                () = sleep_until(deadline_at), if deadline_at.is_some() => {
                    // The timer and `clock` are two sources, so the wake can land a hair before the
                    // deadline by `clock`. It is due by the timer, so the venue moves to it.
                    if let Some(deadline) = deadline {
                        // The cap woke this loop before the deadline: wait again.
                        if capped {
                            continue;
                        }
                        let now = clock.raise_to(deadline);
                        let events = self.venue.advance_time(now);
                        emit.queue(events, None);
                        if self.venue.next_deadline() == Some(deadline) {
                            error!(
                                %exchange,
                                %deadline,
                                "MockExchange venue still reports a deadline it was moved to; \
                                 no longer waking for it"
                            );
                            stuck_deadline = Some(deadline);
                        }
                    }
                },
            }
        }
    }

    /// Books one request against the venue, queuing what it produced and the response it owes.
    ///
    /// The venue books the request against its own ledger before returning, so a later request
    /// already sees it.
    fn book(&mut self, kind: MockExchangeRequestKind, emit: &Emit) {
        match kind {
            MockExchangeRequestKind::FetchAccountSnapshot {
                assets,
                instruments,
                response_tx,
            } => {
                emit.respond(
                    Vec::new(),
                    response_tx,
                    self.venue.account_snapshot(&assets, &instruments),
                );
            }
            MockExchangeRequestKind::FetchBalances {
                response_tx,
                assets,
            } => {
                emit.respond(Vec::new(), response_tx, self.venue.balances(&assets));
            }
            MockExchangeRequestKind::FetchOrdersOpen {
                response_tx,
                instruments,
            } => {
                emit.respond(
                    Vec::new(),
                    response_tx,
                    self.venue.orders_open(&instruments),
                );
            }
            MockExchangeRequestKind::FetchOrdersEnded {
                response_tx,
                orders,
            } => {
                emit.respond(Vec::new(), response_tx, self.venue.orders_ended(&orders));
            }
            MockExchangeRequestKind::FetchBorrowCapacity {
                response_tx,
                instrument,
                side,
            } => {
                emit.respond(
                    Vec::new(),
                    response_tx,
                    self.venue.borrow_capacity(&instrument, side),
                );
            }
            MockExchangeRequestKind::InstructExercise {
                response_tx,
                instrument,
                instruction,
            } => {
                emit.respond(
                    Vec::new(),
                    response_tx,
                    self.venue.instruct_exercise(&instrument, instruction),
                );
            }
            MockExchangeRequestKind::FetchTrades {
                response_tx,
                start,
                end,
                instruments,
            } => {
                emit.respond(
                    Vec::new(),
                    response_tx,
                    self.venue.trades_between(start, end, &instruments),
                );
            }
            MockExchangeRequestKind::Checkpoint { response_tx } => {
                let checkpoint = self.venue.checkpoint();
                let id = checkpoint.id;
                let event = UnindexedAccountEvent::new(
                    self.venue.exchange,
                    AccountEventKind::VenueCheckpoint(Box::new(checkpoint)),
                );
                emit.respond(vec![event], response_tx, id);
            }
            MockExchangeRequestKind::CancelOrder {
                response_tx,
                request,
            } => {
                // The venue releases what the cancelled order held before returning, so the
                // restatement it owes precedes the response, exactly as an open's does.
                let outcome = self.venue.cancel_order(request);
                emit.respond(outcome.events, response_tx, outcome.response);
            }
            MockExchangeRequestKind::AmendOrder {
                response_tx,
                request,
            } => {
                // As a cancel's: what the amend moved is restated before its answer.
                let outcome = self.venue.amend_order(request);
                emit.respond(outcome.events, response_tx, outcome.response);
            }
            MockExchangeRequestKind::ModifyExternally {
                response_tx,
                cid,
                change,
            } => match self.venue.modify_externally(&cid, change) {
                Ok(events) => emit.respond(events, response_tx, Ok(())),
                Err(error) => emit.respond(Vec::new(), response_tx, Err(error)),
            },
            MockExchangeRequestKind::CorporateAction {
                response_tx,
                action,
                on_applied,
            } => {
                // At the instant the request is booked, not the action's effective one, which the
                // venue's clock may not have reached: applying it then would move the clock there.
                let now = self.venue.time_exchange();
                let outcome = self.venue.apply_corporate_action(&action, now);
                if outcome.response == CorporateActionResponse::Applied
                    && let Some(on_applied) = on_applied
                {
                    on_applied.call();
                }
                emit.respond(outcome.events, response_tx, outcome.response);
            }
            MockExchangeRequestKind::OpenOrder {
                response_tx,
                request,
            } => {
                let outcome = self.venue.open_order(request);
                emit.respond(outcome.events, response_tx, outcome.response);
            }
        }
    }

    /// Applies this driver's latency model, then advances the venue to the resulting instant.
    ///
    /// Returns whatever the advance retired — see [`SimulatedVenue::advance_time`]. The caller must
    /// deliver them; dropping them would leave the client holding an order the venue no longer has.
    #[must_use]
    fn advance_venue_time(&mut self, time_request: Timestamp) -> Vec<UnindexedAccountEvent> {
        #[allow(clippy::expect_used)] // An invariant: the constructors refuse a longer leg.
        let to_venue = SignedDuration::try_from(self.latency.to_venue)
            .expect("a leg within MAX_LATENCY_LEG converts to a SignedDuration");
        let time_exchange = time_request.checked_add(to_venue).unwrap_or(time_request);

        self.venue.advance_time(time_exchange)
    }

    /// Drains queued venue output in order, emitting each batch's account events before its
    /// response.
    ///
    /// Runs until `emit_rx` closes -- which happens when [`MockExchange::run`] returns -- and then
    /// finishes whatever is still queued, so a shutdown cannot strand a booked fill or a swept
    /// expiry.
    async fn emit_queued_output(
        mut emit_rx: mpsc::UnboundedReceiver<PendingEmission>,
        event_tx: broadcast::Sender<UnindexedAccountEvent>,
        exchange: ExchangeId,
    ) {
        while let Some(emission) = emit_rx.recv().await {
            tokio::time::sleep_until(emission.ready_at).await;

            // Order is the venue's contract; this preserves it verbatim.
            for event in emission.events {
                if event_tx.send(event).is_err() {
                    error!(
                        %exchange,
                        "MockExchange failed to send AccountEvent notification to client"
                    );
                }
            }

            // Absent for events nothing requested, such as an order retired by its own deadline.
            if let Some(respond) = emission.respond {
                respond(exchange);
            }
        }
    }

    pub fn account_stream(&self) -> BoxStream<'static, UnindexedAccountEvent> {
        futures::StreamExt::boxed(BroadcastStream::new(self.event_tx.subscribe()).map_while(
            |result| match result {
                Ok(event) => Some(event),
                Err(error) => {
                    error!(
                        ?error,
                        "MockExchange Broadcast AccountStream lagged - terminating"
                    );
                    None
                }
            },
        ))
    }
}

/// Sleeps until `at`, or forever when there is nothing to wait for; the `select!` branch using it
/// is disabled in that case, so the forever is never awaited.
async fn sleep_until(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// A driver's clock, held so that it never moves backwards.
struct MonotonicClock {
    clock: MockExchangeClock,
    latest: Option<Timestamp>,
}

impl MonotonicClock {
    fn new(clock: MockExchangeClock) -> Self {
        Self {
            clock,
            latest: None,
        }
    }

    /// The instant to stamp now: the clock's, unless it is before the latest already stamped.
    fn now(&mut self) -> Timestamp {
        let now = (self.clock)();
        self.raise_to(now)
    }

    /// The instant [`now`](Self::now) would return, without recording it.
    fn peek(&self) -> Timestamp {
        let now = (self.clock)();
        self.latest.map_or(now, |latest| latest.max(now))
    }

    /// Moves the clock to at least `time`, returning the instant to stamp.
    fn raise_to(&mut self, time: Timestamp) -> Timestamp {
        let latest = self.latest.map_or(time, |latest| latest.max(time));
        self.latest = Some(latest);
        latest
    }
}

/// The emission queue as the serving loop sees it: what it owes the client, and how long each
/// batch waits before it is sent.
struct Emit {
    tx: mpsc::UnboundedSender<PendingEmission>,
    exchange: ExchangeId,
    /// How long each batch waits after the venue produced it.
    delay: Duration,
}

impl Emit {
    fn new(
        tx: mpsc::UnboundedSender<PendingEmission>,
        exchange: ExchangeId,
        delay: Duration,
    ) -> Self {
        Self {
            tx,
            exchange,
            delay,
        }
    }

    /// Queues `events`, followed by `response` on `response_tx`.
    fn respond<Response>(
        &self,
        events: Vec<UnindexedAccountEvent>,
        response_tx: oneshot::Sender<Response>,
        response: Response,
    ) where
        Response: Send + 'static,
    {
        let respond: Respond = Box::new(move |exchange| {
            if response_tx.send(response).is_err() {
                error!(
                    %exchange,
                    kind = std::any::type_name::<Response>(),
                    "MockExchange failed to send oneshot response to client"
                );
            }
        });
        self.queue(events, Some(respond));
    }

    /// Queues account events, and any response they precede, for the emitter to drain in order.
    ///
    /// Everything this venue produces goes through here rather than to `event_tx` directly, so
    /// that emission order equals production order across *all* of it -- fills, expiries, cancel
    /// restatements and responses alike. Sending any of them inline would let it overtake a batch
    /// still waiting out its latency, and an absolute balance delivered out of order is the wrong
    /// balance, not merely a late one.
    ///
    /// # Why a queue rather than a task per fill
    /// A balance is an **absolute snapshot**, not a delta: successive fills report `9_999_500`,
    /// then `9_999_000`, then `9_998_500`. Applying them out of order therefore does not merely
    /// reorder history, it yields the wrong balance. Each fill previously got its own
    /// [`tokio::spawn`]. Those tasks raced -- at zero latency they all become runnable at once
    /// -- so snapshots reached the client in arbitrary order and the last to *arrive* won. One
    /// queue, drained by one task, makes emission order equal booking order by construction.
    fn queue(&self, events: Vec<UnindexedAccountEvent>, respond: Option<Respond>) {
        if events.is_empty() && respond.is_none() {
            return;
        }

        // Stamped at production time, not at emission time, so the delay each batch waits is
        // measured from when the venue produced *it*. The delay is fixed, so these are
        // non-decreasing in queue order and the drain never sleeps away a latency twice.
        let ready_at = tokio::time::Instant::now() + self.delay;

        // Failure means the emitter is gone, which happens only once `run` has returned. There is
        // no client left to notify, so there is nothing to do but say so.
        if self
            .tx
            .send(PendingEmission {
                ready_at,
                events,
                respond,
            })
            .is_err()
        {
            error!(
                exchange = %self.exchange,
                "MockExchange could not queue venue output: the emitter has stopped"
            );
        }
    }
}

/// Sends one response to the channel owed it, erased so that every response type shares one queue.
type Respond = Box<dyn FnOnce(ExchangeId) + Send>;

/// One batch of venue output awaiting emission, held in booking order by [`MockExchange`]'s
/// emitter queue.
///
/// # Why a response is optional
/// Not everything this venue produces answers a request. An order retired by its own deadline is
/// swept whenever the clock advances, so the events belong to nobody's response. They must still be
/// delivered in the same ordered stream as everything else: a balance is an absolute restatement,
/// so an expiry overtaking a fill still queued behind its latency would leave the client holding
/// the wrong balance, which is the exact failure this queue exists to prevent.
struct PendingEmission {
    /// When this batch's latency expires, measured from the instant the venue produced it.
    ready_at: tokio::time::Instant,
    /// The account events the venue produced, in the order it requires.
    events: Vec<UnindexedAccountEvent>,
    /// Sends the response, once every event above has been emitted, if this batch answers a
    /// request at all.
    respond: Option<Respond>,
}

/// Fixtures shared by this module's driver tests and [`venue`]'s state-machine tests.
///
/// They live in the parent rather than beside either set of tests because a private item is visible
/// to descendant modules: `venue::tests` can reach `mock::fixtures`, whereas `mock::tests` could not
/// reach anything declared inside `venue`.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
pub(crate) mod fixtures {
    use crate::order::report::OrderReport;
    use crate::{
        InstrumentAccountSnapshot, UnindexedAccountSnapshot,
        balance::{AssetBalance, Balance},
        client::mock::MockExecutionConfig,
        fee::FeeModelConfig,
        fill::SimFillConfig,
        market::MarketSnapshot,
        order::{
            Order, OrderEvent, OrderKey, OrderKind, TimeInForce, UnindexedOrder,
            id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
            request::{OrderRequestOpen, RequestOpen},
            state::{Open, OrderState},
        },
        position::PositionReport,
    };
    use fnv::FnvHashMap;
    use jiff::Timestamp;
    use rust_decimal::Decimal;
    use rustrade_instrument::{
        Side, Underlying,
        asset::name::AssetNameExchange,
        exchange::ExchangeId,
        instrument::{
            Instrument,
            kind::InstrumentKind,
            name::{InstrumentNameExchange, InstrumentNameInternal},
            quote::InstrumentQuoteAsset,
        },
    };

    pub(super) const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;

    pub(super) fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    pub(super) fn base() -> AssetNameExchange {
        AssetNameExchange::new("BTC")
    }

    pub(super) fn quote() -> AssetNameExchange {
        AssetNameExchange::new("USDT")
    }

    pub(super) fn instrument_name() -> InstrumentNameExchange {
        InstrumentNameExchange::new("BTCUSDT")
    }

    /// A balance with nothing reserved, which is the only shape this venue can model.
    pub(super) fn funded(
        asset: AssetNameExchange,
        amount: Decimal,
    ) -> AssetBalance<AssetNameExchange> {
        AssetBalance {
            asset,
            balance: Balance::new(amount, amount),
            time_exchange: Timestamp::now(),
        }
    }

    /// Zero latency, so a driver's queue is exercised without any wall-clock sleeping.
    pub(super) fn config_from_balances(
        balances: Vec<AssetBalance<AssetNameExchange>>,
        fee_model: FeeModelConfig,
    ) -> MockExecutionConfig {
        config_from_balances_with_fill(balances, fee_model, SimFillConfig::default())
    }

    pub(super) fn config_from_balances_with_fill(
        balances: Vec<AssetBalance<AssetNameExchange>>,
        fee_model: FeeModelConfig,
        fill_model: SimFillConfig,
    ) -> MockExecutionConfig {
        MockExecutionConfig::new(
            EXCHANGE,
            UnindexedAccountSnapshot {
                exchange: EXCHANGE,
                balances,
                instruments: vec![],
            },
            crate::client::mock::VenueLatency::ZERO,
        )
        .with_fee_model(fee_model)
        .with_fill_model(fill_model)
    }

    /// A spot config whose account already holds one open order, as `initial_state` seeds it.
    ///
    /// The only way an order can rest on a venue [`MockExchange`] drives: that venue is
    /// [`VenueRegime::RequestPriced`], which refuses `OrderKind::Limit` outright.
    ///
    /// [`VenueRegime::RequestPriced`]: crate::exchange::mock::venue::VenueRegime::RequestPriced
    pub(super) fn spot_config_holding(
        btc: &str,
        usdt: &str,
        order: UnindexedOrder,
    ) -> MockExecutionConfig {
        MockExecutionConfig::new(
            EXCHANGE,
            UnindexedAccountSnapshot {
                exchange: EXCHANGE,
                balances: vec![funded(base(), d(btc)), funded(quote(), d(usdt))],
                instruments: vec![InstrumentAccountSnapshot {
                    instrument: instrument_name(),
                    orders: vec![OrderReport::state_only(order)],
                    orders_complete: true,
                    position: PositionReport::Unreported,
                    isolated: None,
                }],
            },
            crate::client::mock::VenueLatency::ZERO,
        )
    }

    /// An open buy resting at `price`, retiring itself at `expiry`.
    pub(super) fn seeded_gtd(
        cid: &str,
        price: &str,
        opened: Timestamp,
        expiry: Timestamp,
    ) -> UnindexedOrder {
        Order {
            key: OrderKey {
                exchange: EXCHANGE,
                instrument: instrument_name(),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new(cid),
            },
            side: Side::Buy,
            price: Some(d(price)),
            quantity: d("0.01"),
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodTillDate { expiry },
            state: OrderState::active(Open::new(
                VenueOrderId::Assigned(OrderId::new(cid)),
                opened,
                rust_decimal::Decimal::ZERO,
            )),
        }
    }

    /// The spot fixture: `btc` of the base asset and `usdt` of the quote, both fully free.
    pub(super) fn spot_config(
        btc: &str,
        usdt: &str,
        fee_model: FeeModelConfig,
    ) -> MockExecutionConfig {
        config_from_balances(
            vec![funded(base(), d(btc)), funded(quote(), d(usdt))],
            fee_model,
        )
    }

    pub(super) fn spot_config_with_fill(
        btc: &str,
        usdt: &str,
        fee_model: FeeModelConfig,
        fill_model: SimFillConfig,
    ) -> MockExecutionConfig {
        config_from_balances_with_fill(
            vec![funded(base(), d(btc)), funded(quote(), d(usdt))],
            fee_model,
            fill_model,
        )
    }

    pub(super) fn instruments_of(
        instrument: Instrument<ExchangeId, AssetNameExchange>,
    ) -> FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>> {
        let mut instruments = FnvHashMap::default();
        instruments.insert(instrument.name_exchange.clone(), instrument);
        instruments
    }

    pub(super) fn spot_instruments()
    -> FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>> {
        instruments_of(Instrument {
            exchange: EXCHANGE,
            name_internal: InstrumentNameInternal::new("btcusdt"),
            name_exchange: instrument_name(),
            underlying: Underlying {
                base: base(),
                quote: quote(),
            },
            quote: InstrumentQuoteAsset::UnderlyingQuote,
            kind: InstrumentKind::Spot,
            spec: None,
            data_venue: None,
        })
    }

    /// A Market order carrying the snapshot the venue will price it against.
    ///
    /// The snapshot is set on the request rather than passed alongside it, because
    /// [`RequestOpen::market`] is the venue's only price source and a second copy on the same path
    /// could disagree with it.
    pub(super) fn request(
        instrument: InstrumentNameExchange,
        side: Side,
        quantity: &str,
        market: Option<MarketSnapshot>,
    ) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
        OrderEvent {
            key: OrderKey {
                exchange: EXCHANGE,
                instrument,
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new("test-cid"),
            },
            state: RequestOpen {
                market,
                ..RequestOpen::new(
                    side,
                    None, // Market orders don't have a limit price
                    d(quantity),
                    OrderKind::Market,
                    TimeInForce::ImmediateOrCancel,
                )
            },
        }
    }

    /// `request`, carrying `effect` as its [`RequestOpen::margin_effect`].
    pub(super) fn with_effect(
        mut request: OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
        effect: crate::margin::MarginEffect,
    ) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
        request.state = request.state.with_margin_effect(effect);
        request
    }

    pub(super) fn buy_request(
        quantity: &str,
        market: Option<MarketSnapshot>,
    ) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
        request(instrument_name(), Side::Buy, quantity, market)
    }

    pub(super) fn sell_request(
        quantity: &str,
        market: Option<MarketSnapshot>,
    ) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
        request(instrument_name(), Side::Sell, quantity, market)
    }

    /// The terms a plainly resting order carries: on the book until somebody cancels it.
    pub(super) fn gtc() -> TimeInForce {
        TimeInForce::GoodUntilCancelled { post_only: false }
    }

    /// A Limit order at `price`, carrying its own `cid` so several can rest at once.
    ///
    /// `market` is deliberately `None`: a limit order is judged and priced against the venue's own
    /// market, never against a snapshot its sender stamped.
    pub(super) fn limit_request(
        cid: &str,
        side: Side,
        quantity: &str,
        price: &str,
        time_in_force: TimeInForce,
    ) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
        OrderEvent {
            key: OrderKey {
                exchange: EXCHANGE,
                instrument: instrument_name(),
                strategy: StrategyId::new("test"),
                cid: ClientOrderId::new(cid),
            },
            state: RequestOpen::new(
                side,
                Some(d(price)),
                d(quantity),
                OrderKind::Limit,
                time_in_force,
            ),
        }
    }

    /// Both sides of a book and no trade price, which is what an L1-only feed supplies.
    pub(super) fn book(best_bid: &str, best_ask: &str) -> MarketSnapshot {
        MarketSnapshot {
            best_bid: Some(d(best_bid)),
            best_ask: Some(d(best_ask)),
            last_price: None,
        }
    }

    /// A trade price and no book, which is what a trades-only feed supplies.
    pub(super) fn traded(last_price: &str) -> MarketSnapshot {
        MarketSnapshot {
            best_bid: None,
            best_ask: None,
            last_price: Some(d(last_price)),
        }
    }

    /// A snapshot whose three prices are all `price`, wrapped as the venue receives it.
    pub(super) fn market_prices(price: &str) -> Option<MarketSnapshot> {
        let p = Some(d(price));
        Some(MarketSnapshot {
            best_bid: p,
            best_ask: p,
            last_price: p,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::{fixtures::*, *};
    use crate::market::MarketSnapshot;
    use crate::order::amend::AmendSupport;
    use crate::{
        AccountEventKind,
        fee::FeeModelConfig,
        order::{
            OrderEvent, OrderKey,
            id::ClientOrderId,
            request::RequestCancel,
            state::{InactiveOrderState, OrderState},
        },
    };
    use rust_decimal::Decimal;
    use rustrade_instrument::Side;

    /// A [`SimulatedVenue`] balance is an absolute restatement, so emission order *is* the answer.
    ///
    /// Each fill used to be emitted by its own spawned task. Those tasks raced, so the snapshots
    /// `9_999_500`, `9_999_000`, `9_998_500`, ... reached the client in arbitrary order and the
    /// last to arrive won — which is not the same thing as the last to be booked. That went
    /// unnoticed only because the timestamp each snapshot carries is derived from a clock
    /// contaminated with wall-clock time, and so happened to be unique and increasing, letting the
    /// engine discard the out-of-order ones as stale. Correcting that clock removes the accident.
    ///
    /// Asserted on the broadcast stream rather than on any downstream balance, because the ordering
    /// is the venue's contract to keep: the engine cannot repair snapshots it receives out of order.
    ///
    /// # Why this must stay multi-threaded
    /// The race is between spawned tasks. On a `current_thread` runtime they are serialised by the
    /// scheduler and this test passes against the unfixed code, detecting nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn open_order_emissions_are_ordered_across_fills() {
        const FILLS: usize = 8;
        const DEBIT_PER_FILL: &str = "500";

        let usdt_start = "10000000";

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = broadcast::channel(64);

        let exchange = MockExchange::new(
            spot_config("100", usdt_start, FeeModelConfig::default()),
            request_rx,
            event_tx,
            spot_instruments(),
        );

        let driver = tokio::spawn(exchange.run());

        let mut responses = Vec::with_capacity(FILLS);
        for nth in 0..FILLS {
            let (response_tx, response_rx) = oneshot::channel();
            let mut request = buy_request("0.01", market_prices("50000"));
            request.key.cid = ClientOrderId::new(format!("cid-{nth}"));

            request_tx
                .send(MockExchangeRequest::open_order(
                    Timestamp::now(),
                    response_tx,
                    request,
                ))
                .unwrap();
            responses.push(response_rx);
        }

        // Closing the request channel ends `run`, which drains the emitter before returning.
        drop(request_tx);
        driver.await.unwrap();

        for response in responses {
            let response = response.await.expect("every open is answered");
            assert!(
                matches!(
                    response.state,
                    OrderState::Active(_) | OrderState::Inactive(_)
                ),
                "the account is funded and the instrument priced, so every open fills: {response:?}"
            );
        }

        // Each fill also restates the base it received; this test pins the quote it paid with.
        let balances = std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event.kind {
                AccountEventKind::BalanceSnapshot(snapshot) if snapshot.0.asset == quote() => {
                    Some(snapshot.0.balance.total)
                }
                _ => None,
            })
            .collect::<Vec<_>>();

        // One quote snapshot per fill, each debiting the quote asset by the same notional.
        let expected = (1..=FILLS)
            .map(|nth| d(usdt_start) - d(DEBIT_PER_FILL) * Decimal::from(nth))
            .collect::<Vec<_>>();

        assert_eq!(
            balances, expected,
            "balance snapshots must reach the client in the order the venue booked them"
        );
    }

    /// The async driver builds its venue from the configuration, slippage included.
    #[tokio::test]
    async fn the_driver_fills_at_the_configured_slippage() {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = broadcast::channel(16);
        let config = spot_config("100", "10000000", FeeModelConfig::default())
            .with_slippage(crate::slippage::SlippageConfig::fixed(d("0.01")).unwrap());
        let exchange = MockExchange::new(config, request_rx, event_tx, spot_instruments());
        let driver = tokio::spawn(exchange.run());

        let (response_tx, response_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                response_tx,
                buy_request("0.01", market_prices("50000")),
            ))
            .unwrap();
        response_rx.await.expect("the open is answered");
        drop(request_tx);
        driver.await.unwrap();

        let prices = std::iter::from_fn(|| events.try_recv().ok())
            .filter_map(|event| match event.kind {
                AccountEventKind::Trade(trade) => Some(trade.price),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(prices, vec![d("50500")], "50,000 bought 1% above");
    }

    /// A cancel is rejected by the venue, and the driver answers the channel it was asked on.
    ///
    /// The rejection itself is the venue's own; what this pins is that the driver
    /// forwards it rather than leaving the caller's `oneshot` to be dropped — which is what the
    /// previous, mistyped implementation did, since it could not produce the channel's response
    /// type at all.
    /// An order retired by its own deadline reaches the client, in the emitter's queue rather than
    /// around it.
    ///
    /// The sweep runs synchronously at the top of `run`'s loop, while the emitter may still be
    /// asleep waiting out an earlier batch's latency. Sending it straight to `event_tx` would let
    /// it overtake that batch — and a balance is an absolute restatement, so a snapshot applied out
    /// of order leaves the client holding the wrong number, not merely a late one. This asserts the
    /// expiry lands *after* the fill booked before it.
    #[tokio::test(start_paused = true)]
    async fn a_swept_expiry_is_emitted_behind_the_fill_booked_before_it() {
        let opened = Timestamp::now();
        let expiry = opened + SignedDuration::from_secs(30);

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = broadcast::channel(64);

        let mut config =
            spot_config_holding("100", "10000000", seeded_gtd("gtd", "1", opened, expiry));
        // Non-zero, so the emitter is genuinely asleep when the next request sweeps.
        config.latency = VenueLatency::round_trip(Duration::from_millis(50));

        let exchange = MockExchange::new(config, request_rx, event_tx, spot_instruments());
        let driver = tokio::spawn(exchange.run());

        // Booked before the deadline, so its fill is queued and still waiting out its latency.
        let (fill_tx, fill_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::open_order(
                opened,
                fill_tx,
                buy_request("0.01", market_prices("50000")),
            ))
            .unwrap();

        // A second request stamped past the deadline: advancing the clock for it sweeps the
        // seeded order while the fill above is still in the emitter's queue.
        let (snapshot_tx, snapshot_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::fetch_account_snapshot(
                expiry + SignedDuration::from_secs(1),
                Vec::new(),
                Vec::new(),
                snapshot_tx,
            ))
            .unwrap();

        drop(request_tx);
        driver.await.unwrap();
        fill_rx.await.expect("the open is answered");
        let _ = snapshot_rx.await;

        let kinds = std::iter::from_fn(|| events.try_recv().ok())
            .map(|event| match event.kind {
                AccountEventKind::BalanceSnapshot(_) => "balance",
                AccountEventKind::Trade(_) => "trade",
                AccountEventKind::OrderSnapshot(_) => "order",
                _ => "other",
            })
            .collect::<Vec<_>>();

        assert_eq!(
            kinds,
            ["balance", "balance", "trade", "order"],
            "the fill's events must all precede the sweep, which for a seeded order — held with \
             no reservation — owes only its terminal snapshot"
        );
    }

    #[tokio::test]
    async fn a_cancel_request_is_answered_rather_than_dropped() {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);

        let exchange = MockExchange::new(
            spot_config("100", "10000", FeeModelConfig::default()),
            request_rx,
            event_tx,
            spot_instruments(),
        );
        let driver = tokio::spawn(exchange.run());

        let (response_tx, response_rx) = oneshot::channel();
        let open = buy_request("1", market_prices("50000"));
        request_tx
            .send(MockExchangeRequest::cancel_order(
                Timestamp::now(),
                response_tx,
                OrderEvent {
                    key: open.key,
                    state: RequestCancel { id: None },
                },
            ))
            .unwrap();

        let response = response_rx.await.expect("a cancel must be answered");
        assert!(
            response.state.is_err(),
            "this venue rests no orders, so a cancel must be rejected: {response:?}"
        );

        drop(request_tx);
        driver.await.unwrap();
    }

    /// The assets and instruments a snapshot request names reach the venue, which reports only
    /// their balances and entries: here the spot instrument, listed though it has no order.
    #[tokio::test]
    async fn a_snapshot_request_reports_only_the_assets_and_instruments_it_names() {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);
        let exchange = MockExchange::new(
            spot_config("100", "10000", FeeModelConfig::default()),
            request_rx,
            event_tx,
            spot_instruments(),
        );
        let driver = tokio::spawn(exchange.run());

        let (response_tx, response_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::fetch_account_snapshot(
                Timestamp::now(),
                vec![quote()],
                vec![instrument_name()],
                response_tx,
            ))
            .unwrap();
        let snapshot = response_rx
            .await
            .expect("a snapshot must be answered")
            .unwrap();

        let assets = snapshot
            .balances
            .iter()
            .map(|balance| balance.asset.clone())
            .collect::<Vec<_>>();
        assert_eq!(assets, [quote()]);
        let instruments = snapshot
            .instruments
            .iter()
            .map(|entry| entry.instrument.clone())
            .collect::<Vec<_>>();
        assert_eq!(instruments, [instrument_name()]);

        drop(request_tx);
        driver.await.unwrap();
    }

    /// The instruments an open-order or trade request names reach the venue, which refuses one
    /// it does not trade and reads the others: here the spot instrument's one fill.
    #[tokio::test]
    async fn an_open_order_or_trade_request_passes_its_instruments_to_the_venue() {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);
        let exchange = MockExchange::new(
            spot_config("100", "10000", FeeModelConfig::default()),
            request_rx,
            event_tx,
            spot_instruments(),
        );
        let driver = tokio::spawn(exchange.run());

        let (open_tx, open_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                open_tx,
                buy_request("0.01", market_prices("50000")),
            ))
            .unwrap();
        open_rx.await.unwrap();

        let orders_open = |instruments: Vec<InstrumentNameExchange>| {
            let (orders_tx, orders_rx) = oneshot::channel();
            request_tx
                .send(MockExchangeRequest::fetch_orders_open(
                    Timestamp::now(),
                    instruments,
                    orders_tx,
                ))
                .unwrap();
            orders_rx
        };
        let trades = |instruments: Vec<InstrumentNameExchange>| {
            let (trades_tx, trades_rx) = oneshot::channel();
            request_tx
                .send(MockExchangeRequest::fetch_trades(
                    Timestamp::now(),
                    trades_tx,
                    Timestamp::now() - SignedDuration::from_hours(1),
                    Timestamp::now() + SignedDuration::from_hours(1),
                    instruments,
                ))
                .unwrap();
            trades_rx
        };

        let unknown = InstrumentNameExchange::new("ETHUSDT");
        let refused = |read: Result<(), crate::error::UnindexedApiError>| matches!(read, Err(crate::error::ApiError::InstrumentInvalid(name, _)) if name == unknown);
        let unknown_orders: Result<Vec<_>, _> = orders_open(vec![unknown.clone()]).await.unwrap();
        assert!(refused(unknown_orders.map(drop)));
        let unknown_trades: Result<Vec<_>, _> = trades(vec![unknown.clone()]).await.unwrap();
        assert!(refused(unknown_trades.map(drop)));

        assert!(
            orders_open(vec![instrument_name()])
                .await
                .unwrap()
                .unwrap()
                .is_empty(),
            "the market order filled whole"
        );
        let fills = trades(vec![instrument_name()]).await.unwrap().unwrap();
        assert_eq!(
            fills
                .iter()
                .map(|trade| trade.instrument.clone())
                .collect::<Vec<_>>(),
            [instrument_name()]
        );

        drop(request_tx);
        driver.await.unwrap();
    }

    /// The mock client's order-state lookup reaches the venue's ledger and back: an order that
    /// filled is reported, and one the venue never held is omitted.
    #[tokio::test]
    async fn an_order_state_lookup_is_answered_from_the_ledger() {
        use crate::client::{OrderStatusClient, mock::MockExecution};

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = broadcast::channel(16);
        let exchange = MockExchange::new(
            spot_config("100", "10000000", FeeModelConfig::default()),
            request_rx,
            event_tx,
            spot_instruments(),
        );
        let driver = tokio::spawn(exchange.run());

        let open = buy_request("1", market_prices("50000"));
        let (response_tx, response_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                response_tx,
                open.clone(),
            ))
            .unwrap();
        let opened = response_rx.await.expect("an open must be answered");
        assert!(matches!(
            opened.state,
            OrderState::Inactive(InactiveOrderState::FullyFilled(_))
        ));

        let client = MockExecution {
            mocked_exchange: EXCHANGE,
            clock: Timestamp::now,
            request_tx: request_tx.clone(),
            event_rx,
            amend_support: AmendSupport::NONE,
        };
        let unknown = OrderKey {
            cid: ClientOrderId::new("never-opened"),
            ..open.key.clone()
        };
        let ended = client
            .fetch_ended_orders(&[open.key.clone(), unknown])
            .await
            .expect("the venue is running");

        let [order] = ended.as_slice() else {
            panic!("only the filled order is reported: {ended:?}");
        };
        assert_eq!(order.key, open.key);
        assert!(matches!(order.state, InactiveOrderState::FullyFilled(_)));

        drop(client);
        drop(request_tx);
        driver.await.unwrap();
    }

    /// What the mock client's borrow capacity query gets back from a running driver, for an order
    /// on BTCUSDT on `side`, from a venue configured as `config`.
    async fn borrow_capacity_from(
        config: crate::client::mock::MockExecutionConfig,
        side: Side,
    ) -> Result<crate::BorrowCapacity, crate::error::UnindexedClientError> {
        use crate::client::{BorrowCapacityClient, mock::MockExecution};

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = broadcast::channel(16);
        let exchange = MockExchange::new(config, request_rx, event_tx, spot_instruments());
        let driver = tokio::spawn(exchange.run());

        let client = MockExecution {
            mocked_exchange: EXCHANGE,
            clock: Timestamp::now,
            request_tx,
            event_rx,
            amend_support: AmendSupport::NONE,
        };
        let capacity = client.fetch_borrow_capacity(&instrument_name(), side).await;

        drop(client);
        driver.await.unwrap();
        capacity
    }

    /// The mock client's borrow capacity query reaches the venue and back.
    #[tokio::test]
    async fn a_borrow_capacity_query_is_answered_by_the_venue() {
        use crate::margin::{MarginEffect, SpotMarginConfig};

        let config = spot_config("0", "10000", FeeModelConfig::default()).with_spot_margin(
            SpotMarginConfig::new(quote(), Decimal::from(3), MarginEffect::Borrow).unwrap(),
        );

        let capacity = borrow_capacity_from(config, Side::Buy)
            .await
            .expect("a margin venue lends against BTCUSDT");

        assert_eq!(
            capacity,
            crate::BorrowCapacity::new(quote()).with_borrowable_now(Decimal::from(20_000))
        );
    }

    /// A venue's refusal to report a capacity reaches the client as the venue's API error.
    #[tokio::test]
    async fn a_borrow_capacity_the_venue_refuses_is_an_api_error() {
        let error = borrow_capacity_from(
            spot_config("0", "10000", FeeModelConfig::default()),
            Side::Sell,
        )
        .await
        .expect_err("a cash venue lends against nothing");

        assert!(
            matches!(
                &error,
                crate::error::ClientError::Api(crate::error::ApiError::InstrumentInvalid(
                    instrument,
                    _,
                )) if *instrument == instrument_name()
            ),
            "{error:?}"
        );
    }

    /// The mock client's exercise instruction reaches the venue and comes back with its answer:
    /// the ack for a held long, an exercise refusal for an option held flat, and the refusal of an
    /// instrument that is not an option, each as the venue gave it.
    #[tokio::test]
    async fn an_exercise_instruction_is_answered_by_the_venue() {
        use crate::{
            client::{OptionExerciseClient, mock::MockExecution},
            error::{ApiError, ClientError, ExerciseRefusal},
            exercise::{ExerciseAck, ExerciseInstruction, ExerciseQuantity},
            expiry::LongOptionExpiry,
        };
        use rustrade_instrument::{
            Underlying,
            instrument::{
                kind::{
                    InstrumentKind,
                    option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
                },
                name::InstrumentNameInternal,
                quote::InstrumentQuoteAsset,
            },
        };

        // A call on the base asset, listed beside the spot pair. The venue prices requests, so it
        // lapses its longs: it could never price the underlying to exercise one.
        let option = |name: &str| Instrument {
            exchange: EXCHANGE,
            name_internal: InstrumentNameInternal::new(name.to_lowercase()),
            name_exchange: InstrumentNameExchange::new(name),
            underlying: Underlying {
                base: base(),
                quote: quote(),
            },
            quote: InstrumentQuoteAsset::UnderlyingQuote,
            kind: InstrumentKind::Option(OptionContract {
                contract_size: d("1"),
                settlement_asset: quote(),
                kind: OptionKind::Call,
                exercise: OptionExercise::American,
                settlement: OptionSettlement::Physical,
                expiry: Timestamp::new(4_102_444_800, 0).unwrap(),
                strike: d("50000"),
            }),
            spec: None,
            data_venue: None,
        };
        let (held, flat) = (
            InstrumentNameExchange::new("BTC-C50000"),
            InstrumentNameExchange::new("BTC-C60000"),
        );
        let mut instruments = spot_instruments();
        for name in [&held, &flat] {
            instruments.insert(name.clone(), option(name.name()));
        }
        let mut config = spot_config("0", "10000", FeeModelConfig::default());
        config.long_option_expiry = LongOptionExpiry::Lapse;

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = broadcast::channel(16);
        let exchange = MockExchange::new(config, request_rx, event_tx, instruments);
        let driver = tokio::spawn(exchange.run());
        let client = MockExecution {
            mocked_exchange: EXCHANGE,
            clock: Timestamp::now,
            request_tx,
            event_rx,
            amend_support: AmendSupport::NONE,
        };
        let lapse = ExerciseInstruction::Lapse {
            contracts: ExerciseQuantity::WholePosition,
        };
        let (response_tx, response_rx) = oneshot::channel();
        client
            .request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                response_tx,
                request(held.clone(), Side::Buy, "1", market_prices("100")),
            ))
            .unwrap();
        let _ = response_rx.await.expect("the buy is answered");

        assert_eq!(
            client.instruct_exercise(&held, lapse).await,
            Ok(ExerciseAck::new(lapse))
        );
        assert!(
            matches!(
                client.instruct_exercise(&flat, lapse).await,
                Err(ClientError::Api(ApiError::ExerciseRefused(
                    ExerciseRefusal::NoPosition
                )))
            ),
            "an option held flat is refused"
        );
        let error = client
            .instruct_exercise(&instrument_name(), lapse)
            .await
            .expect_err("BTCUSDT is not an option");

        assert!(
            matches!(
                &error,
                crate::error::ClientError::Api(crate::error::ApiError::InstrumentInvalid(
                    instrument,
                    _,
                )) if *instrument == instrument_name()
            ),
            "{error:?}"
        );
        drop(client);
        driver.await.unwrap();
    }

    /// A request-priced driver answers a fetch after the output booked before it, so a balance
    /// read while a fill is in flight is never older than the fill's own restatement.
    #[tokio::test(start_paused = true)]
    async fn a_fetch_is_answered_after_the_fill_booked_before_it() {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = broadcast::channel(64);
        let mut config = spot_config("0", "10000000", FeeModelConfig::default());
        config.latency = VenueLatency::round_trip(Duration::from_millis(50));
        let exchange = MockExchange::new(config, request_rx, event_tx, spot_instruments());
        let driver = tokio::spawn(exchange.run());

        let (open_tx, open_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                open_tx,
                buy_request("0.01", market_prices("50000")),
            ))
            .unwrap();
        let (balances_tx, balances_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::fetch_balances(
                Timestamp::now(),
                vec![quote()],
                balances_tx,
            ))
            .unwrap();

        balances_rx.await.expect("the fetch is answered");
        let kinds = std::iter::from_fn(|| events.try_recv().ok())
            .map(|event| event_name(&event))
            .collect::<Vec<_>>();
        assert!(
            kinds.contains(&"trade"),
            "the fill booked before the fetch is emitted before the fetch is answered: {kinds:?}"
        );

        open_rx.await.expect("the open is answered");
        drop(request_tx);
        driver.await.unwrap();
    }

    /// `new_market_driven` refuses a venue that would ignore its feed.
    #[test]
    #[should_panic(expected = "request-priced venue")]
    fn a_market_driven_driver_refuses_a_request_priced_venue() {
        let config = spot_config("0", "10000", FeeModelConfig::default());
        let (_request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);
        let _ = MockExchange::new_market_driven(
            SimulatedVenue::new(&config, spot_instruments()),
            VenueLatency::ZERO,
            request_rx,
            event_tx,
            futures::StreamExt::boxed(futures::stream::empty()),
            Arc::new(Timestamp::now),
        );
    }

    fn event_name(event: &UnindexedAccountEvent) -> &'static str {
        match &event.kind {
            AccountEventKind::BalanceSnapshot(_) => "balance",
            AccountEventKind::Trade(_) => "trade",
            AccountEventKind::OrderSnapshot(_) => "order",
            AccountEventKind::StreamTerminated(_) => "terminated",
            _ => "other",
        }
    }

    /// A market-driven driver under test: its channels, a clock moving with tokio's, and the
    /// running task.
    struct Paper {
        request_tx: mpsc::UnboundedSender<MockExchangeRequest>,
        market_tx: mpsc::UnboundedSender<MarketFeedEvent>,
        events: broadcast::Receiver<UnindexedAccountEvent>,
        driver: tokio::task::JoinHandle<()>,
        /// The instant the clock read when the driver started.
        start: Timestamp,
    }

    impl Paper {
        /// Runs `config` market-driven, on a clock that reads `start` now and moves with tokio's.
        fn start(config: MockExecutionConfig) -> Self {
            let start = Timestamp::new(1_700_000_000, 0).unwrap();
            let anchor = tokio::time::Instant::now();
            let clock: MockExchangeClock = Arc::new(move || {
                start + SignedDuration::try_from(anchor.elapsed()).expect("a test runs for less")
            });
            Self::start_on(config, clock, start)
        }

        fn start_on(
            config: MockExecutionConfig,
            clock: MockExchangeClock,
            start: Timestamp,
        ) -> Self {
            let (request_tx, request_rx) = mpsc::unbounded_channel();
            let (event_tx, events) = broadcast::channel(256);
            let (market_tx, market_rx) = mpsc::unbounded_channel();
            let exchange = MockExchange::new_market_driven(
                SimulatedVenue::new_market_driven(&config, spot_instruments()),
                config.latency,
                request_rx,
                event_tx,
                futures::StreamExt::boxed(tokio_stream::wrappers::UnboundedReceiverStream::new(
                    market_rx,
                )),
                clock,
            );
            Self {
                request_tx,
                market_tx,
                events,
                driver: tokio::spawn(exchange.run()),
                start,
            }
        }

        fn observe(&self, snapshot: MarketSnapshot) {
            self.market_tx
                .send(MarketFeedEvent::Observation {
                    instrument: instrument_name(),
                    observation: MarketObservation::new(snapshot),
                })
                .unwrap();
        }

        async fn open(
            &self,
            request: crate::order::request::OrderRequestOpen<ExchangeId, InstrumentNameExchange>,
        ) -> crate::order::Order<
            ExchangeId,
            InstrumentNameExchange,
            crate::order::state::UnindexedOrderState,
        > {
            let (response_tx, response_rx) = oneshot::channel();
            self.request_tx
                .send(MockExchangeRequest::open_order(
                    Timestamp::now(),
                    response_tx,
                    request,
                ))
                .unwrap();
            response_rx.await.expect("an open is answered")
        }

        /// The next account event, waiting for it in tokio's (paused) time.
        async fn next_event(&mut self) -> UnindexedAccountEvent {
            tokio::time::timeout(std::time::Duration::from_secs(3600), self.events.recv())
                .await
                .expect("an account event arrives")
                .expect("the account channel is open")
        }

        /// Account events up to and including the first trade.
        async fn until_trade(
            &mut self,
        ) -> crate::trade::Trade<AssetNameExchange, InstrumentNameExchange> {
            loop {
                if let AccountEventKind::Trade(trade) = self.next_event().await.kind {
                    return trade;
                }
            }
        }

        async fn stop(self) {
            drop(self.request_tx);
            self.driver.await.unwrap();
        }
    }

    fn priced(price: &str) -> MarketSnapshot {
        market_prices(price).unwrap()
    }

    /// A [`MarketFeedEvent::Stale`] naming the instrument, and the feed ending, each reach the
    /// venue: under `Wait`, an immediate-or-cancel order on a market observed fresh a moment ago
    /// is then refused, naming the feed.
    #[tokio::test(start_paused = true)]
    async fn a_paper_venue_refuses_an_immediate_order_once_its_feed_is_reported_down() {
        let ioc = |cid: &str| {
            let mut request = request(instrument_name(), Side::Buy, "1", None);
            request.key.cid = ClientOrderId::new(cid);
            request.state.time_in_force = crate::order::TimeInForce::ImmediateOrCancel;
            request
        };
        let refused = |state: &crate::order::state::UnindexedOrderState| {
            matches!(
                state,
                OrderState::Inactive(InactiveOrderState::OpenFailed(
                    crate::error::OrderError::Rejected(crate::error::ApiError::OrderRejected(reason))
                )) if reason.contains("feed was reported down")
            )
        };

        for end_feed in [false, true] {
            let mut config = spot_config("0", "100000", FeeModelConfig::default());
            config.stale_market = crate::fill::StaleMarketPolicy::Wait {
                max_age: std::time::Duration::from_secs(3600),
            };
            let mut paper = Paper::start(config);
            paper.observe(priced("50000"));

            let before = paper.open(ioc("before")).await;
            assert!(!refused(&before.state), "{:?}", before.state);

            if end_feed {
                // Replacing the only sender ends the feed.
                paper.market_tx = mpsc::unbounded_channel().0;
            } else {
                paper
                    .market_tx
                    .send(MarketFeedEvent::Stale {
                        instruments: vec![instrument_name()],
                    })
                    .unwrap();
            }

            let after = paper.open(ioc("after")).await;
            assert!(
                refused(&after.state),
                "end_feed {end_feed}: {:?}",
                after.state
            );
            paper.stop().await;
        }
    }

    /// A limit order rests on a market-driven driver, and fills when a later observation crosses
    /// it, with nothing requesting the fill. Its response takes the whole round trip, and the fill
    /// the market causes pays the way back alone.
    #[tokio::test(start_paused = true)]
    async fn a_paper_limit_rests_then_fills_when_the_market_crosses_it() {
        let mut config = spot_config("0", "100000", FeeModelConfig::default());
        config.latency = VenueLatency::new(Duration::from_millis(70), Duration::from_millis(30));
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));

        let sent = tokio::time::Instant::now();
        let response = paper
            .open(limit_request("rest", Side::Buy, "1", "49000", gtc()))
            .await;
        assert!(
            matches!(response.state, OrderState::Active(_)),
            "a limit below the market rests: {response:?}"
        );
        assert_eq!(
            sent.elapsed(),
            std::time::Duration::from_millis(100),
            "the way to the venue and back"
        );

        let crossed = tokio::time::Instant::now();
        paper.observe(priced("48000"));
        let trade = paper.until_trade().await;
        assert_eq!(
            crossed.elapsed(),
            std::time::Duration::from_millis(30),
            "a fill nothing requested pays only the way back"
        );
        assert_eq!(trade.quantity, d("1"));
        assert!(
            trade.price <= d("49000"),
            "a buy limit never pays more: {trade:?}"
        );
        paper.stop().await;
    }

    /// A request is booked once its way to the venue has passed, against the market
    /// held then, as a backtest of the same venue books it.
    #[tokio::test(start_paused = true)]
    async fn a_paper_request_is_booked_against_the_market_when_it_arrives() {
        let mut config = spot_config("0", "10000000", FeeModelConfig::default());
        config.latency = VenueLatency::new(Duration::from_millis(70), Duration::from_millis(30));
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));

        let (response_tx, response_rx) = oneshot::channel();
        paper
            .request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                response_tx,
                // The snapshot a request carries prices nothing on a market-driven venue.
                buy_request("0.01", market_prices("1")),
            ))
            .unwrap();
        // Still on its way: the market moves before the order reaches the venue at 70 ms.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        paper.observe(priced("51000"));

        let trade = paper.until_trade().await;
        assert_eq!(
            trade.price,
            d("51000"),
            "booked against the market as it arrived"
        );
        assert_eq!(
            trade.time_exchange,
            paper.start + SignedDuration::from_millis(70),
            "stamped when it reached the venue"
        );
        response_rx.await.expect("the open is answered");
        paper.stop().await;
    }

    /// An order's deadline falls when it is due, with no market event or request to move the
    /// clock.
    #[tokio::test(start_paused = true)]
    async fn a_paper_order_expires_at_its_deadline_in_a_quiet_market() {
        let config = spot_config("0", "100000", FeeModelConfig::default());
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));
        let expiry = paper.start + SignedDuration::from_secs(10);
        let started = tokio::time::Instant::now();

        let response = paper
            .open(limit_request(
                "gtd",
                Side::Buy,
                "1",
                "49000",
                crate::order::TimeInForce::GoodTillDate { expiry },
            ))
            .await;
        assert!(matches!(response.state, OrderState::Active(_)));

        let expired = loop {
            let event = paper.next_event().await;
            if let AccountEventKind::OrderSnapshot(order) = event.kind
                && matches!(
                    order.0.order.state,
                    OrderState::Inactive(InactiveOrderState::Expired(_))
                )
            {
                break order.0;
            }
        };
        let OrderState::Inactive(InactiveOrderState::Expired(expired)) = expired.order.state else {
            unreachable!("matched above")
        };
        assert_eq!(expired.time_exchange, expiry, "retired at its own deadline");
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(10),
            "and not before that time has passed: {:?}",
            started.elapsed()
        );
        paper.stop().await;
    }

    /// A lagged feed ends the account stream after everything booked before it, and the venue
    /// keeps serving.
    #[tokio::test(start_paused = true)]
    async fn a_lagged_paper_feed_ends_the_account_stream_after_the_fills_before_it() {
        let config = spot_config("0", "10000000", FeeModelConfig::default());
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));
        paper.open(buy_request("0.01", None)).await;
        paper
            .market_tx
            .send(MarketFeedEvent::Lagged { missed: 3 })
            .unwrap();

        let mut kinds = Vec::new();
        while kinds.last() != Some(&"terminated") {
            kinds.push(event_name(&paper.next_event().await));
        }
        assert!(
            kinds.contains(&"trade"),
            "the fill booked before the lag precedes the termination: {kinds:?}"
        );

        let response = paper.open(buy_request("0.01", None)).await;
        assert!(
            matches!(
                response.state,
                OrderState::Inactive(InactiveOrderState::FullyFilled(_))
            ),
            "the venue keeps trading after the lag: {response:?}"
        );
        paper.stop().await;
    }

    /// Once the feed ends, the driver trades on the last market it saw.
    #[tokio::test(start_paused = true)]
    async fn a_paper_driver_keeps_trading_once_its_feed_ends() {
        let config = spot_config("0", "10000000", FeeModelConfig::default());
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));
        // The replacement's receiver is dropped at once; dropping the original ends the feed.
        let (replacement, _) = mpsc::unbounded_channel();
        drop(std::mem::replace(&mut paper.market_tx, replacement));

        paper.open(buy_request("0.01", None)).await;
        assert_eq!(paper.until_trade().await.price, d("50000"));
        paper.stop().await;
    }

    /// A clock that steps back does not move the venue back: the stamp holds at the latest one.
    #[tokio::test(start_paused = true)]
    async fn a_paper_clock_that_steps_back_does_not_move_the_venue_back() {
        let later = Timestamp::new(1_700_000_000, 0).unwrap();
        let reading = Arc::new(std::sync::Mutex::new(later));
        let clock: MockExchangeClock = {
            let reading = Arc::clone(&reading);
            Arc::new(move || *reading.lock().unwrap())
        };
        let config = spot_config("0", "10000000", FeeModelConfig::default());
        let mut paper = Paper::start_on(config, clock, later);
        paper.observe(priced("50000"));
        // Settles the observation before the clock steps back.
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        *reading.lock().unwrap() = later - SignedDuration::from_secs(100);

        paper.open(buy_request("0.01", None)).await;
        assert_eq!(paper.until_trade().await.time_exchange, later);
        paper.stop().await;
    }

    /// A request-priced driver books a request its way to the venue after the request was made,
    /// answers it the whole round trip of real time later, and a trades fetch bounded by the
    /// booking instant includes the trade.
    #[tokio::test(start_paused = true)]
    async fn a_request_priced_request_is_booked_its_way_to_the_venue_after_it_was_made() {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);
        let mut config = spot_config("0", "10000000", FeeModelConfig::default());
        config.latency = VenueLatency::new(Duration::from_millis(70), Duration::from_millis(30));
        let exchange = MockExchange::new(config, request_rx, event_tx, spot_instruments());
        let driver = tokio::spawn(exchange.run());

        let made = Timestamp::new(1_700_000_000, 0).unwrap();
        let (open_tx, open_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::open_order(
                made,
                open_tx,
                buy_request("0.01", market_prices("50000")),
            ))
            .unwrap();
        let sent = tokio::time::Instant::now();
        open_rx.await.expect("the open is answered");
        assert_eq!(
            sent.elapsed(),
            Duration::from_millis(100),
            "answered the whole round trip later"
        );

        let booked = made + SignedDuration::from_millis(70);
        let (trades_tx, trades_rx) = oneshot::channel();
        request_tx
            .send(MockExchangeRequest::fetch_trades(
                made,
                trades_tx,
                made,
                booked,
                Vec::new(),
            ))
            .unwrap();
        let trades = trades_rx.await.expect("the fetch is answered").unwrap();
        assert_eq!(
            trades
                .iter()
                .map(|trade| trade.time_exchange)
                .collect::<Vec<_>>(),
            vec![booked],
            "booked at the way to the venue, and a bound at that instant includes it"
        );
        drop(request_tx);
        driver.await.unwrap();
    }

    /// Closing the request channel does not drop a request still on its way to the venue.
    #[tokio::test(start_paused = true)]
    async fn a_paper_request_in_flight_is_answered_after_the_request_channel_closes() {
        let mut config = spot_config("0", "10000000", FeeModelConfig::default());
        config.latency = VenueLatency::round_trip(Duration::from_millis(100));
        let paper = Paper::start(config);
        paper.observe(priced("50000"));

        let (response_tx, response_rx) = oneshot::channel();
        paper
            .request_tx
            .send(MockExchangeRequest::open_order(
                Timestamp::now(),
                response_tx,
                buy_request("0.01", None),
            ))
            .unwrap();
        drop(paper.request_tx);

        let response = response_rx.await.expect("the open is still answered");
        assert!(matches!(response.state, OrderState::Inactive(_)));
        paper.driver.await.unwrap();
    }

    /// Both legs may reach the driver's limit, and neither may pass it.
    #[test]
    fn latency_fits_up_to_the_limit_on_each_leg() {
        let limit = MockExchange::MAX_LATENCY_LEG;
        let over = limit + Duration::from_nanos(1);
        assert!(MockExchange::latency_fits(VenueLatency::new(limit, limit)));
        assert!(!MockExchange::latency_fits(VenueLatency::new(
            over,
            Duration::ZERO
        )));
        assert!(!MockExchange::latency_fits(VenueLatency::new(
            Duration::ZERO,
            over
        )));
    }

    /// A driver given a leg past the limit refuses to be built, rather than letting a tokio timer
    /// cut the wait short or overflow.
    #[tokio::test]
    #[should_panic(expected = "latency leg longer than")]
    async fn a_driver_refuses_a_latency_leg_past_the_limit() {
        let (_request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);
        let mut config = spot_config("0", "10000000", FeeModelConfig::default());
        config.latency = VenueLatency::new(
            MockExchange::MAX_LATENCY_LEG + Duration::from_nanos(1),
            Duration::ZERO,
        );
        let _ = MockExchange::new(config, request_rx, event_tx, spot_instruments());
    }

    /// The driver's `Debug` names it, whichever mode it runs in.
    #[tokio::test]
    async fn a_driver_debug_names_the_driver() {
        let (_request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, _events) = broadcast::channel(16);
        let config = spot_config("0", "10000000", FeeModelConfig::default());
        let exchange = MockExchange::new(config, request_rx, event_tx, spot_instruments());
        assert!(format!("{exchange:?}").contains("MockExchange"));
    }

    /// Before the venue has observed an instrument a market order is refused, while a resting
    /// limit is accepted and can then be cancelled.
    #[tokio::test(start_paused = true)]
    async fn a_paper_venue_refuses_a_market_order_before_the_first_observation_and_cancels_a_rest()
    {
        let mut config = spot_config("0", "10000000", FeeModelConfig::default());
        config.latency = VenueLatency::round_trip(Duration::from_millis(100));
        let paper = Paper::start(config);

        let refused = paper.open(buy_request("0.01", None)).await;
        assert!(
            matches!(refused.state, OrderState::Inactive(_)),
            "nothing to price a market order from: {refused:?}"
        );

        let rest = limit_request("rest", Side::Buy, "1", "49000", gtc());
        let key = rest.key.clone();
        let resting = paper.open(rest).await;
        assert!(matches!(resting.state, OrderState::Active(_)));

        let (response_tx, response_rx) = oneshot::channel();
        paper
            .request_tx
            .send(MockExchangeRequest::cancel_order(
                Timestamp::now(),
                response_tx,
                OrderEvent {
                    key,
                    state: RequestCancel { id: None },
                },
            ))
            .unwrap();
        let cancelled = response_rx.await.expect("the cancel is answered");
        assert!(cancelled.state.is_ok(), "{cancelled:?}");
        paper.stop().await;
    }

    /// A client of a market-driven driver declares the amends its venue's config allows, and an
    /// amend it sends is booked its way to the venue later and answered a round trip later, after
    /// the balance it restated.
    #[tokio::test(start_paused = true)]
    async fn a_paper_venue_amends_a_resting_order_its_client_sends() {
        use crate::{
            client::{ExecutionClient, mock::MockExecution},
            order::{
                OrderKey,
                amend::{AmendPatch, AmendTarget, RequestAmend},
                state::ActiveOrderState,
            },
        };

        let mut config = spot_config("0", "100000", FeeModelConfig::default());
        config.latency = VenueLatency::round_trip(Duration::from_millis(100));
        let support = config.amend.support();
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));
        let rest = limit_request("rest", Side::Buy, "1", "49000", gtc());
        let resting = paper.open(rest.clone()).await;
        let OrderState::Active(ActiveOrderState::Open(open)) = resting.state else {
            panic!("a limit below the market rests: {resting:?}");
        };
        let rested = paper.next_event().await;
        assert!(matches!(rested.kind, AccountEventKind::BalanceSnapshot(_)));

        let client = MockExecution {
            mocked_exchange: EXCHANGE,
            clock: Timestamp::now,
            request_tx: paper.request_tx.clone(),
            event_rx: paper.events.resubscribe(),
            amend_support: support,
        };
        assert_eq!(client.amend_support(), support);
        let instrument = instrument_name();
        let request = OrderEvent {
            key: OrderKey {
                exchange: rest.key.exchange,
                instrument: &instrument,
                strategy: rest.key.strategy.clone(),
                cid: rest.key.cid.clone(),
            },
            state: RequestAmend::new(
                open.id.clone(),
                AmendPatch::default().with_price(d("48000")),
                AmendTarget {
                    side: Side::Buy,
                    price: Some(d("49000")),
                    quantity: d("1"),
                    kind: crate::order::OrderKind::Limit,
                    time_in_force: gtc(),
                    reduce_only: None,
                },
                Decimal::ZERO,
            ),
        };

        let sent = tokio::time::Instant::now();
        let answer = client.amend_order(request).await;

        assert_eq!(sent.elapsed(), std::time::Duration::from_millis(100));
        let amended = answer.state.expect("the amend is made");
        assert_eq!(amended.price, Some(d("48000")));
        assert_eq!(amended.open.id, open.id);
        assert_eq!(answer.key, rest.key);
        let AccountEventKind::BalanceSnapshot(restated) = paper.next_event().await.kind else {
            panic!("the amend restates the hold it moved");
        };
        assert_eq!(restated.0.balance.free, d("52000"));

        drop(client);
        paper.stop().await;
    }

    /// A resting order changed from outside any client is reported only on the account stream:
    /// the restated hold, then the order as it now rests, stating every term. The hook's own
    /// answer comes after them.
    #[tokio::test(start_paused = true)]
    async fn a_paper_venue_reports_an_external_modification_on_its_stream() {
        use crate::order::{amend::AmendPatch, report::ReportedTerms};

        let mut paper = Paper::start(spot_config("0", "100000", FeeModelConfig::default()));
        paper.observe(priced("50000"));
        let rest = limit_request("rest", Side::Buy, "1", "49000", gtc());
        let _ = paper.open(rest.clone()).await;
        assert!(matches!(
            paper.next_event().await.kind,
            AccountEventKind::BalanceSnapshot(_)
        ));

        let (response_tx, response_rx) = oneshot::channel();
        paper
            .request_tx
            .send(MockExchangeRequest::modify_externally(
                Timestamp::now(),
                response_tx,
                rest.key.cid.clone(),
                AmendPatch::default().with_price(d("48000")),
            ))
            .unwrap();

        assert!(matches!(
            paper.next_event().await.kind,
            AccountEventKind::BalanceSnapshot(_)
        ));
        let AccountEventKind::OrderSnapshot(report) = paper.next_event().await.kind else {
            panic!("the order is reported as it now rests");
        };
        assert_eq!(report.0.order.key, rest.key);
        assert_eq!(report.0.order.price, Some(d("48000")));
        assert_eq!(report.0.reported, ReportedTerms::ALL);
        assert_eq!(response_rx.await.expect("the hook is answered"), Ok(()));
        paper.stop().await;
    }

    /// A split sent to a paper venue cancels its resting order on the split instrument, reported
    /// on the account stream ahead of the answer, and leaves a market order on it unpriced until
    /// the instrument is observed again. A second send under the same id changes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_paper_venue_applies_a_split_it_is_sent() {
        use crate::corporate_action::VenueCorporateAction;
        use crate::{
            client::mock::request_corporate_action,
            order::state::{InactiveOrderState, OrderState},
        };
        use rustrade_instrument::corporate_action::{
            CorporateActionKind, SplitRatio, SplitRoundingPolicy,
        };

        let mut paper = Paper::start(spot_config("0", "100000", FeeModelConfig::default()));
        paper.observe(priced("50000"));
        let rest = limit_request("rest", Side::Buy, "1", "49000", gtc());
        let _ = paper.open(rest.clone()).await;
        assert!(matches!(
            paper.next_event().await.kind,
            AccountEventKind::BalanceSnapshot(_)
        ));
        async fn send(
            request_tx: &mpsc::UnboundedSender<MockExchangeRequest>,
        ) -> Result<CorporateActionResponse, crate::error::UnindexedClientError> {
            let split = CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(d("2")).unwrap(),
            };
            request_corporate_action(
                request_tx,
                EXCHANGE,
                Timestamp::now(),
                VenueCorporateAction::new(
                    "split-1".into(),
                    instrument_name(),
                    split,
                    SplitRoundingPolicy::Fractional,
                    Timestamp::UNIX_EPOCH,
                ),
                None,
            )
            .await
        }

        let answer = send(&paper.request_tx).await;

        // First, and with the caller's instant rather than the one it was booked at.
        let AccountEventKind::CorporateAction(action) = paper.next_event().await.kind else {
            panic!("the venue announces the split before what it caused");
        };
        assert_eq!(
            (action.id.as_str(), &action.instrument),
            ("split-1", &instrument_name())
        );
        assert_eq!(action.effective_time, Timestamp::UNIX_EPOCH);
        let AccountEventKind::BalanceSnapshot(released) = paper.next_event().await.kind else {
            panic!("the cancel releases the hold first");
        };
        assert_eq!(released.0.balance.free, d("100000"));
        let AccountEventKind::OrderSnapshot(report) = paper.next_event().await.kind else {
            panic!("the order is reported cancelled");
        };
        assert_eq!(report.0.order.key, rest.key);
        assert!(matches!(
            report.0.order.state,
            OrderState::Inactive(InactiveOrderState::Cancelled(_))
        ));
        assert_eq!(answer.unwrap(), CorporateActionResponse::Applied);
        assert_eq!(
            send(&paper.request_tx).await.unwrap(),
            CorporateActionResponse::AlreadyApplied
        );
        paper.stop().await;
    }

    /// The hook of a corporate action is called as the venue books it, a `from_venue` leg ahead of
    /// the answer, and not at all for one the venue does not apply.
    #[tokio::test(start_paused = true)]
    async fn a_corporate_action_s_hook_is_called_as_the_venue_applies_it() {
        use crate::corporate_action::VenueCorporateAction;
        use crate::exchange::mock::request::OnApplied;
        use rustrade_instrument::corporate_action::{
            CorporateActionKind, SplitRatio, SplitRoundingPolicy,
        };

        let mut config = spot_config("0", "100000", FeeModelConfig::default());
        config.latency = VenueLatency {
            to_venue: Duration::from_millis(100),
            from_venue: Duration::from_millis(1_000),
        };
        let paper = Paper::start(config);
        let send = async || {
            let sent = tokio::time::Instant::now();
            let (response_tx, response_rx) = oneshot::channel();
            let (called_tx, called_rx) = oneshot::channel();
            paper
                .request_tx
                .send(MockExchangeRequest::corporate_action(
                    paper.start,
                    response_tx,
                    VenueCorporateAction::new(
                        "split".into(),
                        instrument_name(),
                        CorporateActionKind::StockSplit {
                            ratio: SplitRatio::new(d("2")).unwrap(),
                        },
                        SplitRoundingPolicy::Fractional,
                        paper.start,
                    ),
                    Some(OnApplied::new(move || {
                        let _ = called_tx.send(sent.elapsed().as_millis());
                    })),
                ))
                .unwrap();
            let response = response_rx.await.unwrap();
            (response, called_rx.await.ok(), sent.elapsed().as_millis())
        };

        assert_eq!(
            send().await,
            (CorporateActionResponse::Applied, Some(100), 1_100)
        );
        assert_eq!(
            send().await,
            (CorporateActionResponse::AlreadyApplied, None, 1_100)
        );
        paper.stop().await;
    }

    /// A client whose venue has stopped answers an amend as a lost connection, which its manager
    /// settles by looking the order up.
    #[tokio::test]
    async fn an_amend_to_a_stopped_venue_is_answered_as_offline() {
        use crate::{
            client::{ExecutionClient, mock::MockExecution},
            error::ConnectivityError,
            order::{
                OrderKey, OrderKind,
                amend::{AmendPatch, AmendTarget, RequestAmend},
                id::{StrategyId, VenueOrderId},
            },
        };

        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (_event_tx, event_rx) = broadcast::channel(1);
        drop(request_rx);
        let client = MockExecution {
            mocked_exchange: EXCHANGE,
            clock: Timestamp::now,
            request_tx,
            event_rx,
            amend_support: crate::client::mock::AmendConfig::FULL.support(),
        };
        let instrument = instrument_name();
        let key = OrderKey {
            exchange: EXCHANGE,
            instrument: &instrument,
            strategy: StrategyId::new("test"),
            cid: ClientOrderId::new("rest"),
        };

        let answer = client
            .amend_order(OrderEvent {
                key: key.clone(),
                state: RequestAmend::new(
                    VenueOrderId::ClientAssigned,
                    AmendPatch::default().with_quantity(d("2")),
                    AmendTarget {
                        side: Side::Buy,
                        price: Some(d("49000")),
                        quantity: d("1"),
                        kind: OrderKind::Limit,
                        time_in_force: gtc(),
                        reduce_only: None,
                    },
                    Decimal::ZERO,
                ),
            })
            .await;

        assert_eq!(answer.key, key.into_owned_instrument());
        assert!(matches!(
            answer.state,
            Err(crate::error::OrderError::Connectivity(
                ConnectivityError::ExchangeOffline(EXCHANGE)
            ))
        ));
    }

    /// A deadline further out than a tokio timer can wait is retired at its own instant, not early.
    #[tokio::test(start_paused = true)]
    async fn a_paper_deadline_beyond_the_longest_sleep_is_retired_on_time() {
        let config = spot_config("0", "100000", FeeModelConfig::default());
        let mut paper = Paper::start(config);
        paper.observe(priced("50000"));
        let expiry = paper.start + SignedDuration::from_hours(24 * 3 * 365);
        let started = tokio::time::Instant::now();

        paper
            .open(limit_request(
                "far",
                Side::Buy,
                "1",
                "49000",
                crate::order::TimeInForce::GoodTillDate { expiry },
            ))
            .await;

        let expired = loop {
            let event = paper
                .events
                .recv()
                .await
                .expect("the account channel is open");
            if let AccountEventKind::OrderSnapshot(order) = event.kind
                && let OrderState::Inactive(InactiveOrderState::Expired(expired)) =
                    order.0.order.state
            {
                break expired;
            }
        };
        assert_eq!(expired.time_exchange, expiry);
        assert!(started.elapsed() >= std::time::Duration::from_secs(3 * 365 * 24 * 60 * 60));
        paper.stop().await;
    }
}
