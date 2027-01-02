use crate::{
    engine::{execution_tx::MultiExchangeTxMap, state::position::PositionSeed},
    error::RustradeError,
    execution::{
        builder::{generate_mock_exchange_instruments, validate_supported_instrument_kinds},
        request::ExecutionRequest,
        sim::{MarketHistory, SimStart, SimStartError, SimVenue},
    },
};
use fnv::FnvHashMap;
use jiff::{SignedDuration, Timestamp};
use rustrade_execution::{
    client::{
        ExecutionClient,
        mock::{ClosedSessionPolicy, MockExecution, MockExecutionConfig},
    },
    exchange::mock::{
        SimulatedVenue,
        venue::{SimulatedVenueSnapshot, VenueRegime},
    },
    fill::FillModel,
    holding_cost::HoldingCostModel,
    indexer::AccountEventIndexer,
    map::generate_execution_instrument_map,
    margin::MarginInterestModel,
    shortability::ShortabilityProvider,
    stock_borrow::StockBorrowModel,
};
use rustrade_instrument::{
    calendar::SessionCalendar,
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
};
use rustrade_integration::{
    channel::{UnboundedTx, mpsc_unbounded},
    collection::FnvIndexMap,
};
use std::sync::Arc;

/// What a simulated venue models beyond its [`MockExecutionConfig`]: the parts that are behaviour
/// or data rather than settings, and so cannot live in a serialisable configuration.
///
/// Passed to [`SimExecutionBuilder::add_venue_with_options`]. The default models nothing extra,
/// which is what [`SimExecutionBuilder::add_venue`] uses.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct SimVenueOptions {
    /// What holding a position on the venue costs over time — see
    /// [`SimulatedVenue::with_holding_costs`]. Charged at each model's boundaries as they fall,
    /// since [`SimRunner`](crate::execution::sim::SimRunner) wakes the venue for each one.
    ///
    /// Shared rather than owned, so the models, and the rate histories they carry, can be built
    /// once for a whole sweep of backtests.
    pub holding_costs: Vec<Arc<dyn HoldingCostModel>>,
    /// What the venue may lend for a short, a CFD's or a margin account's spot sell, and when a
    /// short-sale restriction is in effect — see [`SimulatedVenue::with_shortability`]. `None`
    /// lends without limit.
    pub shortability: Option<Arc<dyn ShortabilityProvider>>,
    /// Prices each taker fill in place of the configuration's
    /// [`fill_model`](MockExecutionConfig::fill_model) — see
    /// [`SimulatedVenue::with_fill_model`]. `None` uses the configured one. The configured
    /// [`slippage`](MockExecutionConfig::slippage) applies to either. Like every option here, it
    /// is not part of the serialisable configuration.
    pub fill_model: Option<Arc<dyn FillModel>>,
    /// What the venue's spot margin loans cost in interest — see
    /// [`SimulatedVenue::with_margin_interest`]. `None` charges none. Needs
    /// [`MockExecutionConfig::spot_margin`]: without it the venue takes no loans, and adding the
    /// venue is refused.
    pub margin_interest: Option<Arc<dyn MarginInterestModel>>,
    /// What the stock the account is short costs to borrow — see
    /// [`SimulatedVenue::with_stock_borrow`]. `None` charges nothing. Needs
    /// [`MockExecutionConfig::spot_margin`], as [`margin_interest`](Self::margin_interest) does.
    pub stock_borrow: Option<Arc<dyn StockBorrowModel>>,
    /// When the venue's trading sessions open and close, and what it does with orders while one
    /// is closed, in place of the configuration's [`sessions`](MockExecutionConfig::sessions) —
    /// see [`SimulatedVenue::with_session_calendar`] and [`ClosedSessionPolicy`]. It replaces the
    /// configured `sessions` entirely, policy included: a day order seeded in the configuration
    /// or held in a restored snapshot is placed by it, and the configured calendar is never
    /// asked. An instrument an entry of
    /// [`session_overrides`](MockExecutionConfig::session_overrides) matches keeps that entry's
    /// sessions. `None` uses the configured ones, if any. With neither, the venue refuses a day
    /// limit order on an instrument no override matches, and trades at every hour.
    pub session_calendar: Option<(Arc<dyn SessionCalendar>, ClosedSessionPolicy)>,
    /// What traded before the session, for the venue's market impact to measure an order's size
    /// against from the start — see [`MarketHistory`]. `None` leaves that window to fill from the
    /// market the venue observes, and it refuses an order that takes until it has. Needs
    /// [`MockExecutionConfig::market_impact`]: adding a venue without it is refused.
    pub market_history: Option<MarketHistory>,
}

impl SimVenueOptions {
    /// These options, also charging what `model` says holding a position costs.
    #[must_use]
    pub fn with_holding_cost(mut self, model: Arc<dyn HoldingCostModel>) -> Self {
        self.holding_costs.push(model);
        self
    }

    /// These options, refusing a short that `provider` does not allow: a CFD's, or a spot sell's
    /// that borrows on a margin account.
    #[must_use]
    pub fn with_shortability(mut self, provider: Arc<dyn ShortabilityProvider>) -> Self {
        self.shortability = Some(provider);
        self
    }

    /// These options, pricing each taker fill with `model` — see [`FillModel`] for what an
    /// implementation must uphold.
    #[must_use]
    pub fn with_fill_model(mut self, model: Arc<dyn FillModel>) -> Self {
        self.fill_model = Some(model);
        self
    }

    /// These options, charging interest on the venue's spot margin loans as `model` says — see
    /// [`MarginInterestModel`].
    #[must_use]
    pub fn with_margin_interest(mut self, model: Arc<dyn MarginInterestModel>) -> Self {
        self.margin_interest = Some(model);
        self
    }

    /// These options, charging what `model` says for the stock the account is short.
    #[must_use]
    pub fn with_stock_borrow(mut self, model: Arc<dyn StockBorrowModel>) -> Self {
        self.stock_borrow = Some(model);
        self
    }

    /// These options, opening and closing the venue's trading sessions as `calendar` says, which
    /// is when a day limit order expires, and handling orders between them as `when_closed` says —
    /// see [`SessionCalendar`] and [`ClosedSessionPolicy`].
    ///
    /// On a candle feed, a candle is in the session if any length of its
    /// [`period`](rustrade_data::subscription::candle::Candle::period) is, and one outside it fills
    /// no resting or held order, unless `when_closed` is [`ClosedSessionPolicy::Off`]. A candle that does not say its period counts as in the session
    /// whatever its instant, so it can fill one at any hour.
    #[must_use]
    pub fn with_session_calendar(
        mut self,
        calendar: Arc<dyn SessionCalendar>,
        when_closed: ClosedSessionPolicy,
    ) -> Self {
        self.session_calendar = Some((calendar, when_closed));
        self
    }

    /// These options, with what traded before the session in `history`, so that the venue can
    /// price an order's share of recent volume from the session's first instant — see
    /// [`MarketHistory`].
    ///
    /// Of `history`, a venue counts the instruments it lists, so the venues of several exchanges
    /// can be given the same one. One that holds nothing of them is refused when the venue is
    /// added. The same options serve a backtest and, through
    /// [`PaperOptions::with_venue`](crate::execution::paper::PaperOptions::with_venue), paper
    /// trading. On a paper venue restored from a checkpoint, the history adds what traded while it
    /// was down.
    #[must_use]
    pub fn with_market_history(mut self, history: MarketHistory) -> Self {
        self.market_history = Some(history);
        self
    }
}

/// The market-driven [`SimulatedVenue`] `config` describes, modelling what `options` add to it,
/// starting from `restore` if given, else from `config`'s initial state.
///
/// Shared by every builder of a market-driven venue, the backtest's and paper trading's, so a
/// configuration and its options build the same venue on both.
///
/// # Errors
/// [`RustradeError::ExecutionBuilder`] if:
/// - `config` is refused by [`SimulatedVenue::try_new_market_driven`], for example because it
///   spells one asset two ways;
/// - `options` carries a [`margin_interest`](SimVenueOptions::margin_interest) model while
///   `config` has no [`spot_margin`](MockExecutionConfig::spot_margin);
/// - `options` carries a [`stock_borrow`](SimVenueOptions::stock_borrow) that
///   [`SimulatedVenue::with_stock_borrow`] refuses;
/// - `restore` is refused by [`SimulatedVenue::from_snapshot`], or is of a venue that was not
///   market-driven;
/// - `options` carries a [`session_calendar`](SimVenueOptions::session_calendar) that cannot
///   place the close of a day order seeded in `config` or held in `restore`;
/// - `options` carries a [`market_history`](SimVenueOptions::market_history) while `config` has no
///   [`market_impact`](MockExecutionConfig::market_impact), or one that holds nothing of an
///   instrument the venue lists, or that names one not indexed.
///
/// The venue has not counted that history yet: [`MarketHistory::fill`] needs the instant its
/// session starts at, which only the caller knows.
///
/// # Panics
/// If an instrument executed on the venue has a kind the venue cannot model: callers check
/// [`MockExecution::SUPPORTED_KINDS`](ExecutionClient::SUPPORTED_KINDS) first.
pub(crate) fn market_driven_venue(
    config: &MockExecutionConfig,
    options: SimVenueOptions,
    instruments: &IndexedInstruments,
    restore: Option<SimulatedVenueSnapshot>,
) -> Result<SimulatedVenue, RustradeError> {
    let SimVenueOptions {
        holding_costs,
        shortability,
        fill_model,
        margin_interest,
        stock_borrow,
        session_calendar,
        market_history,
    } = options;

    let exchange = config.mocked_exchange;

    if margin_interest.is_some() && config.spot_margin.is_none() {
        return Err(RustradeError::ExecutionBuilder(format!(
            "simulated venue {exchange} has a margin interest model but no spot_margin: a cash \
             account takes no loans to charge"
        )));
    }

    if let Some(history) = market_history {
        let used = match config.market_impact {
            Some(_) => {
                history.check_used_by(&generate_execution_instrument_map(instruments, exchange)?)
            }
            None => Err("it has no market_impact, whose window the history fills".to_string()),
        };
        used.map_err(|reason| {
            RustradeError::ExecutionBuilder(format!(
                "simulated venue {exchange} cannot use its market history: {reason}"
            ))
        })?;
    }

    // A calendar in the options replaces the configured sessions, so the venue is built without
    // the latter: otherwise it would already have placed the seeded day orders, which keep the
    // deadline they are first given.
    let without_sessions;
    let config = if session_calendar.is_some() && config.sessions.is_some() {
        let mut config = config.clone();
        config.sessions = None;
        without_sessions = config;
        &without_sessions
    } else {
        config
    };

    let venue_instruments = generate_mock_exchange_instruments(instruments, exchange);
    let venue = match restore {
        None => {
            SimulatedVenue::try_new_market_driven(config, venue_instruments).map_err(|error| {
                RustradeError::ExecutionBuilder(format!(
                    "simulated venue {exchange} cannot be built: {error}"
                ))
            })?
        }
        Some(snapshot) => {
            if snapshot.regime() != VenueRegime::MarketDriven {
                return Err(RustradeError::ExecutionBuilder(format!(
                    "simulated venue {exchange} cannot be restored from a snapshot of a \
                     request-priced venue"
                )));
            }
            SimulatedVenue::from_snapshot(config, venue_instruments, snapshot).map_err(|error| {
                RustradeError::ExecutionBuilder(format!(
                    "simulated venue {exchange} cannot be restored: {error}"
                ))
            })?
        }
    };
    let mut venue = venue.with_holding_costs(holding_costs);
    if let Some(provider) = shortability {
        venue = venue.with_shortability(provider);
    }
    if let Some(model) = fill_model {
        venue = venue.with_fill_model(model);
    }
    if let Some(model) = margin_interest {
        venue = venue.with_margin_interest(model);
    }
    if let Some(model) = stock_borrow {
        venue = venue.with_stock_borrow(model).map_err(|error| {
            RustradeError::ExecutionBuilder(format!(
                "simulated venue {exchange} cannot use its stock borrow model: {error}"
            ))
        })?;
    }
    if let Some((calendar, when_closed)) = session_calendar {
        venue = venue
            .with_session_calendar(calendar, when_closed)
            .map_err(|error| {
                RustradeError::ExecutionBuilder(format!(
                    "simulated venue {exchange} cannot apply its session calendar: {error}"
                ))
            })?;
    }
    Ok(venue)
}

/// Builds the execution half of a deterministic simulation: one [`SimulatedVenue`] per configured
/// exchange, plus the [`MultiExchangeTxMap`] the `Engine` routes requests through.
///
/// This is the deterministic counterpart to [`ExecutionBuilder`], and the difference is what it
/// does with each venue's request receiver. [`ExecutionBuilder`] hands it to an
/// [`ExecutionManager`] running on its own task, which is what makes response timing a function of
/// the tokio scheduler. This builder **keeps** it, so that [`SimRunner`] can drain it inline on the
/// engine's own thread and schedule what it produces in simulated time.
///
/// Nothing here is spawned, connected or awaited: [`build`](Self::build) is synchronous and
/// infallible once the configurations have been accepted.
///
/// [`ExecutionBuilder`]: crate::execution::builder::ExecutionBuilder
/// [`ExecutionManager`]: crate::execution::manager::ExecutionManager
/// [`SimRunner`]: crate::execution::sim::SimRunner
#[derive(Debug)]
pub struct SimExecutionBuilder<'a> {
    instruments: &'a IndexedInstruments,
    venues: FnvIndexMap<ExchangeIndex, SimVenue>,
    execution_txs: FnvHashMap<ExchangeId, (ExchangeIndex, UnboundedTx<ExecutionRequest>)>,
}

impl<'a> SimExecutionBuilder<'a> {
    /// Construct a new `SimExecutionBuilder` using the provided [`IndexedInstruments`].
    pub fn new(instruments: &'a IndexedInstruments) -> Self {
        Self {
            instruments,
            venues: FnvIndexMap::default(),
            execution_txs: FnvHashMap::default(),
        }
    }

    /// Adds a [`SimulatedVenue`] for the exchange the provided [`MockExecutionConfig`] mocks.
    ///
    /// # Latency
    /// The two legs of [`config.latency`](MockExecutionConfig::latency) are the offsets
    /// [`SimRunner`] schedules with: `to_venue` on the way to the venue, `from_venue` on the way
    /// back. Both are **simulated**: no sleeping occurs anywhere on this path, so a run's
    /// wall-clock duration does not scale with the latency being modelled. A request is acted on at
    /// its due time, whether or not any market event falls there.
    ///
    /// # Errors
    /// Returns [`RustradeError::ExecutionBuilder`] if a latency leg is longer than the simulated
    /// clock's whole range (from [`Timestamp::MIN`] to [`Timestamp::MAX`]), if any indexed
    /// instrument executed on this exchange has an [`InstrumentKind`] outside
    /// [`MockExecution::SUPPORTED_KINDS`], or if a configuration for this exchange has already been
    /// added. The kind check runs *before* the instrument projection below, which panics on a kind
    /// it cannot model — so an unbacktestable instrument set is a returned error here rather than
    /// an abort.
    ///
    /// A leg within that range can still carry a request or its answer past [`Timestamp::MAX`]
    /// when the run's data comes close to it. The run then stops on the instant it cannot
    /// represent: [`SimRunner`] panics, and a [`SimStepper`](crate::execution::sim::SimStepper)
    /// returns an error.
    ///
    /// # Panics
    /// Panics if an instrument references a settlement asset absent from the index, which
    /// [`IndexedInstruments`] construction already rules out.
    ///
    /// [`InstrumentKind`]: rustrade_instrument::instrument::kind::InstrumentKind
    /// [`MockExecution::SUPPORTED_KINDS`]: rustrade_execution::client::ExecutionClient::SUPPORTED_KINDS
    /// [`SimRunner`]: crate::execution::sim::SimRunner
    pub fn add_venue(self, config: MockExecutionConfig) -> Result<Self, RustradeError> {
        self.add_venue_with_options(config, SimVenueOptions::default())
    }

    /// Adds a [`SimulatedVenue`] for the exchange `config` mocks, modelling what `options` add
    /// to it — see [`SimVenueOptions`].
    ///
    /// Otherwise exactly [`add_venue`](Self::add_venue), whose latency, errors and panics apply.
    ///
    /// # Errors
    /// Also returns [`RustradeError::ExecutionBuilder`] if `options` carries a
    /// [`margin_interest`](SimVenueOptions::margin_interest) model while `config` has no
    /// [`spot_margin`](MockExecutionConfig::spot_margin), or a
    /// [`stock_borrow`](SimVenueOptions::stock_borrow) that
    /// [`SimulatedVenue::with_stock_borrow`] refuses. So too for a
    /// [`market_history`](SimVenueOptions::market_history) while `config` has no
    /// [`market_impact`](MockExecutionConfig::market_impact), one that holds no bar or trade of an
    /// instrument this venue lists, or one that names an instrument not indexed. One that goes on
    /// into the session is refused by what runs it, which knows when that starts.
    pub fn add_venue_with_options(
        self,
        config: MockExecutionConfig,
        options: SimVenueOptions,
    ) -> Result<Self, RustradeError> {
        self.insert_venue(config, options, None)
    }

    /// Add the venue `config` mocks, recording `position_seeds` as the positions it starts with.
    fn insert_venue(
        mut self,
        config: MockExecutionConfig,
        options: SimVenueOptions,
        position_seeds: Option<Vec<PositionSeed>>,
    ) -> Result<Self, RustradeError> {
        let exchange = config.mocked_exchange;
        // The whole range of the simulated clock; no run can carry a request further than this.
        let clock_range = Timestamp::MAX.duration_since(Timestamp::MIN);
        let leg = |leg: std::time::Duration, name: &str| {
            SignedDuration::try_from(leg)
                .ok()
                .filter(|leg| *leg <= clock_range)
                .ok_or_else(|| {
                    RustradeError::ExecutionBuilder(format!(
                        "simulated venue {exchange}: latency leg {name} of {leg:?} is longer \
                         than the simulated clock's whole range"
                    ))
                })
        };
        let to_venue = leg(config.latency.to_venue, "to_venue")?;
        let from_venue = leg(config.latency.from_venue, "from_venue")?;

        validate_supported_instrument_kinds(
            self.instruments,
            exchange,
            <MockExecution<fn() -> Timestamp> as ExecutionClient>::SUPPORTED_KINDS,
        )?;

        // Market-driven: `SimRunner::poll_next` routes every source market event to this venue
        // before the `Engine` sees it, which is what lets it accept resting orders.
        let market_history = options.market_history.clone();
        let venue = market_driven_venue(&config, options, self.instruments, None)?;

        let instrument_map = generate_execution_instrument_map(self.instruments, exchange)?;
        let index = instrument_map.exchange.key;

        let (execution_tx, execution_rx) = mpsc_unbounded();

        if self
            .execution_txs
            .insert(exchange, (index, execution_tx))
            .is_some()
        {
            return Err(RustradeError::ExecutionBuilder(format!(
                "SimExecutionBuilder does not support duplicate simulated venues: {exchange}"
            )));
        }

        let venue = SimVenue {
            venue,
            indexer: AccountEventIndexer::new(Arc::new(instrument_map)),
            request_rx: execution_rx,
            to_venue,
            from_venue,
            position_seeds,
            market_history,
        };

        self.venues.insert(index, venue);

        Ok(self)
    }

    /// Adds a [`SimulatedVenue`] for the exchange `config` mocks, starting from `start`: its
    /// opening account is derived from `start`, and so are the positions the `Engine` must be
    /// seeded with, which [`SimExecutionBuild::position_seeds`] returns. See [`SimStart`] for how
    /// each side is derived.
    ///
    /// Otherwise exactly [`add_venue_with_options`](Self::add_venue_with_options).
    ///
    /// # Errors
    /// Those of [`add_venue`](Self::add_venue), and [`RustradeError::SimStart`] if `start` cannot
    /// be held by this venue — see [`SimStartError`],
    /// including when `config.initial_state` is not empty, since there would then be two
    /// starting states.
    ///
    /// [`SimStart`]: crate::execution::sim::SimStart
    pub fn add_venue_with_start(
        self,
        mut config: MockExecutionConfig,
        options: SimVenueOptions,
        start: SimStart,
    ) -> Result<Self, RustradeError> {
        let exchange = config.mocked_exchange;

        if !config.initial_state.balances.is_empty() || !config.initial_state.instruments.is_empty()
        {
            return Err(SimStartError::InitialStateNotEmpty { exchange }.into());
        }

        // Before the projection below, which panics on a kind it cannot model.
        validate_supported_instrument_kinds(
            self.instruments,
            exchange,
            <MockExecution<fn() -> Timestamp> as ExecutionClient>::SUPPORTED_KINDS,
        )?;

        let (initial_state, seeds) = start.resolve(
            exchange,
            &generate_mock_exchange_instruments(self.instruments, exchange),
            config.spot_margin.as_ref(),
        )?;
        config.initial_state = initial_state;

        self.insert_venue(config, options, Some(seeds))
    }

    /// Consume this builder, returning the venues and the [`MultiExchangeTxMap`] to hand the
    /// `Engine`.
    ///
    /// Every exchange the [`IndexedInstruments`] knows about gets a slot; one with no simulated
    /// venue gets `None`, which is what keeps the [`ExchangeIndex`]es valid.
    ///
    /// # Panics
    /// Panics if an exchange's [`ExchangeIndex`] disagrees with the one
    /// [`generate_execution_instrument_map`] derived for it. That would misroute every request for
    /// that venue, so it is asserted rather than tolerated.
    pub fn build(mut self) -> SimExecutionBuild {
        let execution_tx_map = self
            .instruments
            .exchanges()
            .iter()
            .map(|exchange| {
                let Some((added_index, added_tx)) = self.execution_txs.remove(&exchange.value)
                else {
                    return (exchange.value, None);
                };

                assert_eq!(
                    exchange.key, added_index,
                    "execution ExchangeIndex != IndexedInstruments Keyed<ExchangeIndex, ExchangeId>"
                );

                (exchange.value, Some(added_tx))
            })
            .collect();

        SimExecutionBuild {
            execution_tx_map,
            venues: self.venues,
        }
    }
}

/// The execution half of a deterministic simulation, ready to be driven.
///
/// Pair `venues` with a market source to build a [`SimRunner`], and hand `execution_tx_map` to the
/// [`Engine`](crate::engine::Engine) that will feed it.
///
/// [`SimRunner`]: crate::execution::sim::SimRunner
#[derive(Debug)]
pub struct SimExecutionBuild {
    /// Routes the `Engine`'s [`ExecutionRequest`]s to the matching simulated venue.
    pub execution_tx_map: MultiExchangeTxMap,
    /// One entry per configured simulated venue, keyed by [`ExchangeIndex`].
    pub venues: FnvIndexMap<ExchangeIndex, SimVenue>,
}

impl SimExecutionBuild {
    /// Every position the venues were started with by a
    /// [`SimStart`], for [`EngineStateBuilder::positions`], so
    /// the `Engine` starts holding what the venues hold.
    ///
    /// Empty when no venue was added with
    /// [`add_venue_with_start`](SimExecutionBuilder::add_venue_with_start).
    ///
    /// [`EngineStateBuilder::positions`]: crate::engine::state::builder::EngineStateBuilder::positions
    pub fn position_seeds(&self) -> Vec<PositionSeed> {
        self.venues
            .values()
            .filter_map(|slot| slot.position_seeds.as_ref())
            .flatten()
            .cloned()
            .collect()
    }
}
