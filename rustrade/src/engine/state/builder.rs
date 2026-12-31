use crate::{
    engine::state::{
        EngineState,
        asset::generate_empty_indexed_asset_states,
        connectivity::generate_empty_indexed_connectivity_states,
        instrument::{
            CorporateActionsCheckpoint, CorporateActionsRestoreError, ExpiryHandling,
            generate_indexed_instrument_states,
        },
        order::Orders,
        position::{
            EngineCheckpoint, OmsMode, PositionCheckpoint, PositionManager, PositionSeed,
            PositionSeedError,
        },
        trading::TradingState,
    },
    statistic::summary::asset::BalanceBasis,
};
use fnv::{FnvHashMap, FnvHashSet};
use jiff::Timestamp;
use rustrade_execution::balance::{AssetBalance, Balance};
use rustrade_instrument::{
    Keyed,
    asset::{AssetIndex, ExchangeAsset, name::AssetNameInternal},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        spec::{OrderQuantityUnits, StepUnavailable},
    },
};
use rustrade_integration::collection::snapshot::Snapshot;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, warn};

/// Why [`EngineStateBuilder::try_build`] refused the builder's data.
///
/// `#[non_exhaustive]`: a further check can be added without breaking downstream exhaustive
/// matches.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
#[non_exhaustive]
pub enum EngineStateBuildError {
    /// A [`PositionSeed`] given to [`EngineStateBuilder::positions`], or a [`PositionCheckpoint`]
    /// in an [`EngineCheckpoint`] given to [`EngineStateBuilder::restored_checkpoint`], was invalid
    /// — see [`PositionSeedError`].
    #[error(transparent)]
    Position(#[from] PositionSeedError),

    /// A balance given to [`EngineStateBuilder::balances`] names an exchange asset the
    /// [`IndexedInstruments`] do not index, so the engine has no state to hold it in.
    #[error(
        "balance names asset {} on {}, which the indexed instruments do not include",
        .0.asset,
        .0.exchange
    )]
    UnknownBalanceAsset(ExchangeAsset<AssetNameInternal>),

    /// [`EngineStateBuilder::expiry_handling`] names an exchange none of the
    /// [`IndexedInstruments`] trades on, so the setting would reach no instrument.
    #[error("expiry handling set for {0}, an exchange none of the instruments trades on")]
    UnknownExpiryExchange(ExchangeId),

    /// A [`CorporateActionsCheckpoint`] in an [`EngineCheckpoint`] given to
    /// [`EngineStateBuilder::restored_checkpoint`] was invalid: see
    /// [`CorporateActionsRestoreError`].
    #[error(transparent)]
    CorporateActions(#[from] CorporateActionsRestoreError),

    /// An [`EngineCheckpoint`] given to [`EngineStateBuilder::restored_checkpoint`] was written in
    /// a format version this release does not restore.
    #[error("checkpoint is format version {found}; this release restores version {supported}")]
    UnsupportedCheckpoint { found: u32, supported: u32 },
}

/// Builder utility for an [`EngineState`] instance.
#[derive(Debug, Clone)]
pub struct EngineStateBuilder<'a, GlobalData, FnInstrumentData> {
    instruments: &'a IndexedInstruments,
    trading_state: Option<TradingState>,
    time_engine_start: Option<Timestamp>,
    global: GlobalData,
    balances: FnvHashMap<ExchangeAsset<AssetNameInternal>, Balance>,
    instrument_data_init: FnInstrumentData,
    /// OMS mode applied to every instrument's [`PositionManager`] at construction.
    ///
    /// Defaults to [`OmsMode::Netting`]. Use [`OmsMode::Hedging`] for strategies that hold
    /// simultaneous long and short positions on the same instrument (e.g. options writing).
    oms_mode: OmsMode,
    /// [`BalanceBasis`] applied to every asset's `TearSheetAssetGenerator` at construction.
    ///
    /// Defaults to [`BalanceBasis::Gross`] (no change for existing/cash users). Use
    /// [`BalanceBasis::NetAsset`] to compute drawdown and end-of-session balance from net asset
    /// value on margin accounts — see its docs for the net-must-stay-positive precondition.
    balance_basis: BalanceBasis,
    /// Venues with a registered execution client, if known — see
    /// [`EngineStateBuilder::execution_venues`].
    execution_venues: Option<FnvHashSet<ExchangeId>>,
    /// Open positions to place in the built state — see [`EngineStateBuilder::positions`].
    positions: Vec<PositionSeed>,
    /// Positions to place in the built state exactly as a checkpoint saved them — see
    /// [`EngineStateBuilder::restored_checkpoint`].
    restored_positions: Vec<PositionCheckpoint>,
    /// Corporate actions to put back on their instruments — see
    /// [`EngineStateBuilder::restored_checkpoint`].
    restored_corporate_actions: Vec<CorporateActionsCheckpoint>,
    /// The first format version among the restored checkpoints that this release does not read.
    unsupported_checkpoint: Option<u32>,
    /// [`ExpiryHandling`] per exchange — see [`EngineStateBuilder::expiry_handling`]. An exchange
    /// not named keeps the default, [`ExpiryHandling::Engine`] with
    /// [`LongOptionExpiry::Exercise`](crate::engine::state::instrument::LongOptionExpiry::Exercise).
    expiry_handling: FnvHashMap<ExchangeId, ExpiryHandling>,
}

impl<'a, GlobalData, FnInstrumentData> EngineStateBuilder<'a, GlobalData, FnInstrumentData> {
    /// Construct a new `EngineStateBuilder` with a layout derived from [`IndexedInstruments`].
    ///
    /// Note that the rest of the [`EngineState`] data can be generated from defaults if that
    /// is all that is needed.
    ///
    /// Note that `ConnectivityStates` will be generated with
    /// [`generate_empty_indexed_connectivity_states`], defaulting to `Health::Reconnecting`.
    pub fn new(
        instruments: &'a IndexedInstruments,
        global: GlobalData,
        instrument_data_init: FnInstrumentData,
    ) -> Self {
        Self {
            instruments,
            time_engine_start: None,
            trading_state: None,
            global,
            balances: FnvHashMap::default(),
            instrument_data_init,
            oms_mode: OmsMode::Netting,
            balance_basis: BalanceBasis::default(),
            execution_venues: None,
            positions: Vec::new(),
            restored_positions: Vec::new(),
            restored_corporate_actions: Vec::new(),
            unsupported_checkpoint: None,
            expiry_handling: FnvHashMap::default(),
        }
    }

    /// Declare which venues have a registered execution client.
    ///
    /// Only these venues are given an account connection to wait on. Without this, the account
    /// dimension is approximated from the instrument model — "is the execution venue of at least one
    /// instrument" — which is correct whenever every venue holding instruments is also traded on,
    /// and wrong for a venue that supplies prices without executing anything.
    ///
    /// That distinction matters for any configuration that prices an instrument on one venue and
    /// trades a *different* instrument on another: the pricing venue would otherwise be assigned
    /// [`VenueRole::Both`](crate::engine::state::connectivity::VenueRole::Both), wait forever on an
    /// account connection nothing will ever establish, and hold
    /// [`ConnectivityStates::global()`](crate::engine::state::connectivity::ConnectivityStates::global())
    /// at [`Health::Reconnecting`](crate::engine::state::connectivity::Health::Reconnecting) for the
    /// life of the run.
    ///
    /// [`SystemBuilder`](crate::system::builder::SystemBuilder) calls this for you from the
    /// execution clients it registers, and [`backtest`](crate::backtest::backtest) reconciles the
    /// roles itself against the clients it builds per run. Provide it by hand when constructing an
    /// `EngineState` for an engine you drive directly, where neither of those applies.
    pub fn execution_venues<Iter>(mut self, venues: Iter) -> Self
    where
        Iter: IntoIterator<Item = ExchangeId>,
    {
        self.execution_venues = Some(venues.into_iter().collect());
        self
    }

    /// Optionally set who settles expiring contracts on `exchange`'s instruments — see
    /// [`ExpiryHandling`].
    ///
    /// Every exchange not named here keeps the default, [`ExpiryHandling::Engine`] with
    /// [`LongOptionExpiry::Exercise`](crate::engine::state::instrument::LongOptionExpiry::Exercise): the engine closes each position with a synthesised
    /// settlement trade, a long option in the money at its intrinsic value. Choose
    /// [`LongOptionExpiry::Lapse`](crate::engine::state::instrument::LongOptionExpiry::Lapse) to settle every long option at zero instead, as when the
    /// caller instructs the venue not to exercise. Choose [`ExpiryHandling::Venue`] for an
    /// exchange whose execution client reports its own trades for an expiry, exercise or
    /// assignment, and whose trades the caller feeds to the engine. Otherwise each position is
    /// closed twice, once by the engine and once by the venue.
    ///
    /// Calling this again for the same exchange replaces the earlier setting. An exchange none of
    /// the instruments trades on is refused by [`Self::try_build`] as
    /// [`EngineStateBuildError::UnknownExpiryExchange`].
    pub fn expiry_handling(mut self, exchange: ExchangeId, handling: ExpiryHandling) -> Self {
        self.expiry_handling.insert(exchange, handling);
        self
    }

    /// Optionally provide the initial `TradingState`.
    ///
    /// Defaults to `TradingState::Disabled`.
    pub fn trading_state(self, value: TradingState) -> Self {
        Self {
            trading_state: Some(value),
            ..self
        }
    }

    /// Optionally provide the `time_engine_start`.
    ///
    /// Providing this is useful for back-test scenarios where the time should be seeded with a
    /// "historical" clock time (eg/ from first historical `MarketEvent`).
    ///
    /// Defaults to `Timestamp::now`
    pub fn time_engine_start(self, value: Timestamp) -> Self {
        Self {
            time_engine_start: Some(value),
            ..self
        }
    }

    /// Optionally set the [`OmsMode`] for all instrument [`PositionManager`]s.
    ///
    /// Defaults to [`OmsMode::Netting`] (at most one position per instrument, backward-compatible).
    /// Set to [`OmsMode::Hedging`] for strategies that simultaneously hold long and short
    /// positions on the same instrument (e.g. options writing alongside long positions).
    ///
    /// # Note — `OmsMode::Hedging` and non-option instruments
    ///
    /// `OmsMode` is applied uniformly to all instruments. Hedging mode is intended for
    /// instruments where multiple concurrent positions are semantically valid (e.g. individual
    /// options legs). Applying it to spot or futures instruments will track each order's fills
    /// as a separate position slot (keyed by order ID) rather than a single net position,
    /// which is almost certainly not what you want for those asset classes.
    pub fn oms_mode(self, mode: OmsMode) -> Self {
        Self {
            oms_mode: mode,
            ..self
        }
    }

    /// Optionally set the [`BalanceBasis`] for all asset `TearSheetAssetGenerator`s.
    ///
    /// Defaults to [`BalanceBasis::Gross`] (drawdown and end-of-session balance computed from gross
    /// `Balance::total`), which is unchanged behaviour for existing and cash users. Set to
    /// [`BalanceBasis::NetAsset`] to compute them from net asset value (`total - borrowed - interest`)
    /// on margin accounts.
    ///
    /// # Precondition (`NetAsset`)
    /// Net-asset drawdown is only well-defined while net asset stays **strictly positive**; see
    /// [`BalanceBasis::NetAsset`] for the silent-failure modes when it is not.
    pub fn balance_basis(self, basis: BalanceBasis) -> Self {
        Self {
            balance_basis: basis,
            ..self
        }
    }

    /// Optionally provide initial exchange asset `Balance`s.
    ///
    /// Useful for back-test scenarios where seeding EngineState with initial `Balance`s is
    /// required.
    ///
    /// Note the internal implementation uses a `HashMap`, so duplicate
    /// `ExchangeAsset<AssetNameInternal>` keys are overwritten.
    ///
    /// Each balance must name an exchange asset the [`IndexedInstruments`] index:
    /// [`Self::try_build`] refuses any other as [`EngineStateBuildError::UnknownBalanceAsset`].
    pub fn balances<BalanceIter, KeyedBalance>(mut self, balances: BalanceIter) -> Self
    where
        BalanceIter: IntoIterator<Item = KeyedBalance>,
        KeyedBalance: Into<Keyed<ExchangeAsset<AssetNameInternal>, Balance>>,
    {
        self.balances.extend(balances.into_iter().map(|keyed| {
            let Keyed { key, value } = keyed.into();

            (key, value)
        }));
        self
    }

    /// Optionally provide open positions the engine starts with.
    ///
    /// The engine builds positions only from fills, so without this a position held across a
    /// process restart is invisible to it: the strategy cannot close it, and risk checks do not
    /// see it. Seed each one here, once, before the engine starts. Also useful for back-tests
    /// that start from an existing portfolio. See [`PositionSeed`] for what a seeded position
    /// holds, and why its entry price must come from the caller.
    /// [`VenuePositionSeeds::from_account_snapshot`](crate::engine::state::position::VenuePositionSeeds::from_account_snapshot)
    /// builds seeds from a venue's account snapshot.
    ///
    /// Seeds are validated by [`Self::try_build`] against the [`OmsMode`] set with
    /// [`Self::oms_mode`], whichever order the two are called in. Repeated calls append.
    pub fn positions<Iter>(mut self, positions: Iter) -> Self
    where
        Iter: IntoIterator<Item = PositionSeed>,
    {
        self.positions.extend(positions);
        self
    }

    /// Optionally restore the engine to an [`EngineCheckpoint`]: its open positions on the
    /// checkpoint's venue, and the corporate actions it had applied there. Give the venue being
    /// restored the same checkpoint's venue half, so the two agree. Repeated calls append, one for
    /// each venue.
    ///
    /// # Positions
    /// Each [`PositionCheckpoint`] is placed in its slot unchanged: its PnL, carry, fees, trades
    /// and the orders that entered it are as they were, so a later fill, cash flow or close treats
    /// it as the engine that saved it would have.
    ///
    /// # Corporate actions
    /// For each instrument a [`CorporateActionsCheckpoint`] names, the built engine:
    /// - skips an action delivered again under an id it had applied;
    /// - gives an option the strike it had, whatever strike the [`IndexedInstruments`] list it
    ///   with. The `instrument_data_init` function is still given the listed one;
    /// - can undo the last split, on the same terms as the engine that saved it. Each instrument's
    ///   data state is then given no state from before the split: see
    ///   [`InstrumentDataState::undo_split`](crate::engine::state::instrument::data::InstrumentDataState::undo_split).
    ///
    /// # Validation
    /// By [`Self::try_build`], which refuses:
    /// - a checkpoint of another [format version](EngineCheckpoint::version);
    /// - a position as it does a [`PositionSeed`]: one with an unknown instrument or asset, a
    ///   non-positive quantity, a slot another restored position or seed already filled, or a
    ///   non-netting slot under [`OmsMode::Netting`]. Unlike seeds, a restored position may list an
    ///   entering order that another restored position or a seed lists, as a live hedging engine
    ///   can leave it; see [`PositionSeedError::DuplicateOrder`];
    /// - corporate actions of an unknown instrument, of one named twice, or of one listed as an
    ///   option when they were saved and not now, or the other way round.
    pub fn restored_checkpoint(mut self, checkpoint: &EngineCheckpoint) -> Self {
        // Destructured, so that a field added to the engine's half fails to compile here until it
        // is restored.
        let EngineCheckpoint {
            version,
            venue: _,
            positions,
            corporate_actions,
        } = checkpoint;
        if *version != EngineCheckpoint::VERSION {
            self.unsupported_checkpoint.get_or_insert(*version);
        }
        self.restored_corporate_actions
            .extend_from_slice(corporate_actions);
        self.restored_positions(positions.iter().cloned())
    }

    /// The positions of [`restored_checkpoint`](Self::restored_checkpoint) alone.
    pub(crate) fn restored_positions<Iter>(mut self, positions: Iter) -> Self
    where
        Iter: IntoIterator<Item = PositionCheckpoint>,
    {
        self.restored_positions.extend(positions);
        self
    }

    /// Use the builder data to generate the associated [`EngineState`].
    ///
    /// If optional data is not provided (eg/ Balances), default values are used (eg/ zero Balance).
    ///
    /// # Panics
    /// Panics if a [`PositionSeed`] provided via [`Self::positions`] or an [`EngineCheckpoint`]
    /// provided via [`Self::restored_checkpoint`] is invalid, if [`Self::balances`] names an
    /// exchange asset the [`IndexedInstruments`] do not index, or if [`Self::expiry_handling`]
    /// names an exchange none of them trades on — see [`Self::try_build`], which returns those as
    /// an [`EngineStateBuildError`] instead.
    pub fn build<InstrumentData>(self) -> EngineState<GlobalData, InstrumentData>
    where
        FnInstrumentData: Fn(
            &'a Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>,
        ) -> InstrumentData,
    {
        #[allow(clippy::panic)] // Documented in this method's `# Panics` section.
        self.try_build()
            .unwrap_or_else(|error| panic!("failed to build EngineState: {error}"))
    }

    /// Use the builder data to generate the associated [`EngineState`], returning an error for
    /// an invalid [`PositionSeed`], [`EngineCheckpoint`],
    /// balance or expiry handling instead of panicking.
    ///
    /// A seed is rejected if it names an instrument the builder was not given, has a
    /// non-positive quantity, targets a slot another seed already filled, names a slot that
    /// does not fit the [`OmsMode`], or names an entering order another seed on its instrument
    /// named — see [`PositionSeedError`]. A restored position is rejected on the same grounds,
    /// except a shared entering order, and also if it names an asset the builder was not given;
    /// see [`Self::restored_checkpoint`]. Both are returned as [`EngineStateBuildError::Position`].
    ///
    /// A balance is rejected as [`EngineStateBuildError::UnknownBalanceAsset`] if it names an
    /// exchange asset the [`IndexedInstruments`] do not index, and an
    /// [`expiry_handling`](Self::expiry_handling) as
    /// [`EngineStateBuildError::UnknownExpiryExchange`] if it names an exchange none of them
    /// trades on.
    ///
    /// A checkpoint of another format version is rejected as
    /// [`EngineStateBuildError::UnsupportedCheckpoint`], and its corporate actions as
    /// [`EngineStateBuildError::CorporateActions`]: see [`Self::restored_checkpoint`].
    ///
    /// Only the first fault found is reported. A checkpoint's version is checked first. Balances
    /// are next, then expiry handling, then positions, then corporate actions; among several faulty
    /// balances, or several unknown expiry exchanges, which one is reported is unspecified.
    ///
    /// Logs, once per build, each instrument without a quantity step (see
    /// [`Instrument::try_quantity_step`]), whose positions and close orders are therefore not
    /// rounded to one: at WARN when the instrument's spec gives no step, at DEBUG when it has no
    /// spec, as when a backtest runs without specs.
    pub fn try_build<InstrumentData>(
        self,
    ) -> Result<EngineState<GlobalData, InstrumentData>, EngineStateBuildError>
    where
        FnInstrumentData: Fn(
            &'a Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>,
        ) -> InstrumentData,
    {
        let Self {
            instruments,
            time_engine_start,
            trading_state,
            global,
            balances,
            instrument_data_init,
            oms_mode,
            balance_basis,
            execution_venues,
            positions,
            restored_positions,
            restored_corporate_actions,
            unsupported_checkpoint,
            expiry_handling,
        } = self;

        if let Some(found) = unsupported_checkpoint {
            return Err(EngineStateBuildError::UnsupportedCheckpoint {
                found,
                supported: EngineCheckpoint::VERSION,
            });
        }

        // Default if not provided
        let time_engine_start = time_engine_start.unwrap_or_else(|| {
            debug!("EngineStateBuilder using Timestamp::now as time_engine_start default");
            Timestamp::now()
        });
        let trading = trading_state.unwrap_or_default();

        // Construct empty ConnectivityStates
        let connectivity =
            generate_empty_indexed_connectivity_states(instruments, execution_venues.as_ref());

        // Update empty AssetStates from provided exchange asset Balances
        let mut assets = generate_empty_indexed_asset_states(instruments, balance_basis);
        for (key, balance) in balances {
            let Some(state) = assets.0.get_mut(&key) else {
                return Err(EngineStateBuildError::UnknownBalanceAsset(key));
            };
            state.update_from_balance(Snapshot(&AssetBalance {
                asset: key.asset,
                balance,
                time_exchange: time_engine_start,
            }))
        }

        // Key each exchange's ExpiryHandling by its ExchangeIndex, which is what an instrument
        // state carries. An exchange outside the index has no instrument to apply it to, so it is
        // refused rather than leaving the instruments the caller meant on the default.
        let expiry_handling = expiry_handling
            .into_iter()
            .map(|(exchange, handling)| {
                instruments
                    .find_exchange_index(exchange)
                    .map(|index| (index, handling))
                    .map_err(|_| EngineStateBuildError::UnknownExpiryExchange(exchange))
            })
            .collect::<Result<FnvHashMap<ExchangeIndex, ExpiryHandling>, _>>()?;

        log_unavailable_quantity_steps(instruments);

        // Kept for the restored positions below, which name their exchange by id.
        let indexed_instruments = instruments;

        // Generate empty InstrumentStates using provided FnInstrumentData etc.
        let mut instruments = generate_indexed_instrument_states(
            instruments,
            time_engine_start,
            move || PositionManager::new(oms_mode),
            Orders::default,
            instrument_data_init,
        );

        // Apply each exchange's ExpiryHandling to its instruments
        for state in instruments.0.values_mut() {
            if let Some(handling) = expiry_handling.get(&state.instrument.exchange) {
                state.expiry_handling = *handling;
            }
        }

        // Seed open positions into their instruments' PositionManagers
        for seed in positions {
            let Some(state) = instruments.0.get_mut(&seed.instrument) else {
                return Err(PositionSeedError::UnknownInstrument {
                    instrument: seed.instrument,
                }
                .into());
            };
            let contract_size = state.instrument.kind.contract_size();
            let quote = state.instrument.underlying.quote;
            seed.seed_into(&mut state.position, state.key, quote, contract_size)?;
        }

        // Place restored positions exactly as they were saved
        for restored in restored_positions {
            let Some(state) = instruments.0.get_mut(restored.instrument()) else {
                return Err(PositionSeedError::UnknownInstrument {
                    instrument: restored.instrument().clone(),
                }
                .into());
            };
            let exchange = indexed_instruments
                .find_exchange(state.instrument.exchange)
                .map_err(|_| PositionSeedError::UnknownInstrument {
                    instrument: restored.instrument().clone(),
                })?;
            restored.restore_into(&mut state.position, state.key, exchange, &assets)?;
        }

        // Put back the corporate actions, which the restored positions are on the scale of
        let mut restored_instruments = FnvHashSet::default();
        for restored in restored_corporate_actions {
            let Some(state) = instruments.0.get_mut(restored.instrument()) else {
                return Err(CorporateActionsRestoreError::UnknownInstrument(
                    restored.instrument().clone(),
                )
                .into());
            };
            if !restored_instruments.insert(state.key) {
                return Err(CorporateActionsRestoreError::DuplicateInstrument(
                    restored.instrument().clone(),
                )
                .into());
            }
            restored.restore_into(state)?;
        }

        Ok(EngineState {
            trading,
            global,
            connectivity,
            assets,
            instruments,
        })
    }
}

/// Log each instrument of `instruments` whose quantity step is unavailable: at WARN when it has a
/// spec that gives none, since its rounding was meant and is now off, and at DEBUG when it has no
/// spec at all, which is normal when running without specs.
fn log_unavailable_quantity_steps(instruments: &IndexedInstruments) {
    for Keyed {
        value: instrument, ..
    } in instruments.instruments()
    {
        let reason = match instrument.try_quantity_step() {
            Ok(_) => continue,
            Err(StepUnavailable::NoSpec) => {
                debug!(
                    instrument = %instrument.name_internal,
                    "instrument has no InstrumentSpec: its positions and close orders are not \
                     rounded to a quantity step"
                );
                continue;
            }
            Err(reason) => reason,
        };
        // The reason names an asset by its index alone: name it too.
        let unit_asset = match &reason {
            StepUnavailable::OtherUnit(OrderQuantityUnits::Asset(index)) => instruments
                .find_asset(*index)
                .ok()
                .map(|asset| &asset.asset.name_internal),
            _ => None,
        };
        warn!(
            instrument = %instrument.name_internal,
            %reason,
            unit_asset = unit_asset.map(tracing::field::display),
            "instrument's InstrumentSpec gives no quantity step: its positions and close orders \
             are not rounded to one"
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::engine::state::instrument::LongOptionExpiry;
    use crate::{
        engine::state::{
            EngineState,
            connectivity::VenueRole,
            position::{CarrySlot, CarryUpdate, PnlUnrealisedUpdate, PositionId},
        },
        statistic::{summary::TradingSummaryGenerator, time::Annual365},
    };
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use rustrade_execution::{
        order::id::{ClientOrderId, OrderId, StrategyId},
        trade::{AssetFees, Trade, TradeId},
    };
    use rustrade_instrument::{
        Side, Underlying,
        asset::Asset,
        instrument::{
            Instrument,
            kind::{InstrumentKind, perpetual::PerpetualContract},
            name::InstrumentNameInternal,
            quote::InstrumentQuoteAsset,
        },
    };

    const SPOT: &str = "binance_spot_btc_usdt";
    const PERP: &str = "binance_futures_usd_btc_usdt_perp";

    /// A spot instrument (contract size 1) and a perpetual with contract size 10, so a seed's
    /// `contract_size` can be seen to come from its own instrument.
    fn seed_instruments() -> IndexedInstruments {
        IndexedInstruments::builder()
            .add_instrument(Instrument::spot(
                ExchangeId::BinanceSpot,
                SPOT,
                "BTCUSDT",
                Underlying::new("btc", "usdt"),
                None,
            ))
            .add_instrument(Instrument::new(
                ExchangeId::BinanceFuturesUsd,
                PERP,
                "BTCUSDT",
                Underlying::new("btc", "usdt"),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Perpetual(PerpetualContract {
                    contract_size: dec!(10),
                    settlement_asset: Asset::new_from_exchange("usdt"),
                }),
                None,
            ))
            .build()
    }

    fn time(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).unwrap()
    }

    fn long_seed(instrument: &str, quantity_abs: Decimal) -> PositionSeed {
        PositionSeed::new(
            instrument,
            Side::Buy,
            quantity_abs,
            dec!(50_000),
            time(1_000),
        )
    }

    fn try_build(
        instruments: &IndexedInstruments,
        oms_mode: OmsMode,
        seeds: Vec<PositionSeed>,
    ) -> Result<EngineState<(), ()>, EngineStateBuildError> {
        EngineState::builder(instruments, (), |_| ())
            .oms_mode(oms_mode)
            .positions(seeds)
            .try_build()
    }

    /// End-to-end seam: `EngineStateBuilder::balance_basis(NetAsset)` rides the asset generators
    /// into the on-demand `TradingSummaryGenerator` (which clones `AssetState.statistics`) and is
    /// stamped onto the output `TradingSummary.basis`.
    #[test]
    fn balance_basis_reaches_output_trading_summary() {
        let instruments = IndexedInstruments::builder()
            .add_instrument(Instrument::spot(
                ExchangeId::BinanceSpot,
                "binance_spot_btc_usdt",
                "BTCUSDT",
                Underlying::new("btc", "usdt"),
                None,
            ))
            .build();

        let state: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .balance_basis(BalanceBasis::NetAsset)
            .build();

        // Summary generator is built on-demand by cloning the per-asset generators, so the basis
        // selected on the builder must surface on the generated summary.
        let mut generator = TradingSummaryGenerator::init(
            Decimal::ZERO,
            Timestamp::MIN,
            Timestamp::MIN,
            &state.instruments,
            &state.assets,
        );

        assert_eq!(generator.generate(Annual365).basis, BalanceBasis::NetAsset);
    }

    /// [`EngineStateBuilder::expiry_handling`] reaches every instrument of the named exchange and
    /// no other.
    #[test]
    fn expiry_handling_reaches_only_the_named_exchanges_instruments() {
        let instruments = seed_instruments();
        let state: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .expiry_handling(ExchangeId::BinanceFuturesUsd, ExpiryHandling::Venue)
            .build();

        let handling = |name: &str| {
            state
                .instruments
                .instrument(&InstrumentNameInternal::new(name))
                .expiry_handling
        };
        assert_eq!(handling(PERP), ExpiryHandling::Venue);
        assert_eq!(
            handling(SPOT),
            ExpiryHandling::Engine(LongOptionExpiry::Exercise)
        );
    }

    /// Expiry handling for an exchange no instrument trades on is refused rather than ignored,
    /// after the balances and before the positions.
    #[test]
    fn expiry_handling_for_an_exchange_no_instrument_trades_on_is_refused() {
        let instruments = seed_instruments();
        let build = |balances: Vec<Keyed<ExchangeAsset<AssetNameInternal>, Balance>>| {
            EngineState::builder(&instruments, (), |_| ())
                .balances(balances)
                .expiry_handling(ExchangeId::BinanceFuturesUsd, ExpiryHandling::Venue)
                .expiry_handling(ExchangeId::Kraken, ExpiryHandling::Venue)
                .positions([long_seed("unknown", dec!(1))])
                .try_build::<()>()
                .map(|_| ())
        };

        assert_eq!(
            build(vec![]),
            Err(EngineStateBuildError::UnknownExpiryExchange(
                ExchangeId::Kraken
            ))
        );
        assert_eq!(
            build(vec![balance(ExchangeId::BinanceSpot, "eth")]),
            Err(EngineStateBuildError::UnknownBalanceAsset(
                ExchangeAsset::new(ExchangeId::BinanceSpot, AssetNameInternal::new("eth"))
            ))
        );
    }

    /// End-to-end seam for [`EngineStateBuilder::execution_venues`]: the declared set has to reach
    /// [`generate_empty_indexed_connectivity_states`] for the built state's roles to differ from
    /// the instrument-model approximation. The generator is unit-tested at its own seam; this pins
    /// the threading between the two, which is otherwise verified nowhere.
    #[test]
    fn declared_execution_venues_reach_the_built_connectivity_states() {
        const DATA: ExchangeId = ExchangeId::BinanceSpot;
        const EXECUTION: ExchangeId = ExchangeId::Coinbase;

        // Two-instrument pattern: `DATA` prices an instrument that is never traded, `EXECUTION`
        // trades a different one. Both are some instrument's `exchange`, so the instrument model
        // alone claims both hold an account.
        let instruments = IndexedInstruments::builder()
            .add_instrument(Instrument::spot(
                DATA,
                "data_venue_xau_usd",
                "XAUUSD",
                Underlying::new("xau", "usd"),
                None,
            ))
            .add_instrument(Instrument::spot(
                EXECUTION,
                "execution_venue_btc_usdt",
                "BTCUSDT",
                Underlying::new("btc", "usdt"),
                None,
            ))
            .build();

        let declared: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .execution_venues([EXECUTION])
            .build();

        assert_eq!(
            declared.connectivity.connectivity(&DATA).role(),
            VenueRole::DataOnly,
            "the declared set is what says nothing executes on the pricing venue"
        );
        assert_eq!(
            declared.connectivity.connectivity(&EXECUTION).role(),
            VenueRole::Both
        );

        // Non-vacuous: without the declaration the same collection approximates `DATA` as `Both`,
        // so the assertion above can only pass if the set was actually threaded through.
        let approximated: EngineState<(), ()> =
            EngineState::builder(&instruments, (), |_| ()).build();

        assert_eq!(
            approximated.connectivity.connectivity(&DATA).role(),
            VenueRole::Both
        );
    }

    /// A netting seed lands in the netting slot with the documented starting values, and takes
    /// its `contract_size` and fee asset from its own instrument.
    #[test]
    fn netting_seed_opens_position_with_documented_starting_values() {
        let instruments = seed_instruments();
        let state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![
                long_seed(SPOT, dec!(0.5)),
                PositionSeed::new(PERP, Side::Sell, dec!(3), dec!(60_000), time(2_000)),
            ],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument(&InstrumentNameInternal::new(SPOT));
        let position = &spot.position.positions[&PositionId::NETTING];
        let quote = spot.instrument.underlying.quote;

        assert_eq!(spot.position.positions.len(), 1);
        assert_eq!(position.instrument, spot.key);
        assert_eq!(position.side, Side::Buy);
        assert_eq!(position.price_entry_average, dec!(50_000));
        assert_eq!(position.quantity_abs, dec!(0.5));
        assert_eq!(position.quantity_abs_max, dec!(0.5));
        assert_eq!(position.pnl_unrealised, Decimal::ZERO);
        assert_eq!(position.pnl_realised, Decimal::ZERO);
        assert_eq!(position.carry, Decimal::ZERO);
        assert_eq!(
            position.fees_enter,
            AssetFees::new(quote, Decimal::ZERO, Some(Decimal::ZERO))
        );
        assert_eq!(position.fees_exit, position.fees_enter);
        assert_eq!(position.time_enter, time(1_000));
        assert_eq!(position.time_exchange_update, time(1_000));
        assert!(position.trades.is_empty());
        assert_eq!(position.contract_size, Decimal::ONE);

        let perp = state
            .instruments
            .instrument(&InstrumentNameInternal::new(PERP));
        let position = &perp.position.positions[&PositionId::NETTING];
        assert_eq!(position.side, Side::Sell);
        assert_eq!(position.contract_size, dec!(10));
    }

    /// A seeded position behaves as one opened by a fill: a closing trade exits it, with realised
    /// PnL measured from the seeded entry price.
    #[test]
    fn seeded_netting_position_is_closed_by_a_fill() {
        let instruments = seed_instruments();
        let mut state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(0.5))],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument_mut(&InstrumentNameInternal::new(SPOT));
        let quote = spot.instrument.underlying.quote;
        let exited = spot
            .update_from_trade(&Trade::new(
                TradeId::new("close"),
                OrderId::new("close"),
                spot.key,
                StrategyId::new("strategy"),
                time(3_000),
                Side::Sell,
                dec!(52_000),
                dec!(0.5),
                None,
                AssetFees::new(quote, Decimal::ZERO, Some(Decimal::ZERO)),
            ))
            .exited
            .expect("a fill for the whole quantity exits the seeded position");

        assert_eq!(exited.position_id, PositionId::NETTING);
        assert_eq!(exited.side, Side::Buy);
        assert_eq!(exited.price_entry_average, dec!(50_000));
        assert_eq!(exited.pnl_realised, dec!(1_000));
        assert_eq!(exited.time_enter, time(1_000));
        assert!(spot.position.positions.is_empty());
    }

    /// Seeded entry fees are held in the quote asset and realised when paid, and unrealised PnL
    /// deducts an exit-fee estimate scaled from them, as for a position opened by a fill.
    #[test]
    fn seeded_entry_fees_are_realised_up_front() {
        let instruments = seed_instruments();
        let state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(0.5)).with_fees_enter(dec!(5))],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument(&InstrumentNameInternal::new(SPOT));
        let position = &spot.position.positions[&PositionId::NETTING];
        let quote = spot.instrument.underlying.quote;

        assert_eq!(
            position.fees_enter,
            AssetFees::new(quote, dec!(5), Some(dec!(5)))
        );
        assert_eq!(
            position.fees_exit,
            AssetFees::new(quote, Decimal::ZERO, Some(Decimal::ZERO))
        );
        assert_eq!(position.pnl_realised, dec!(-5));

        let mut position = position.clone();
        assert_eq!(
            position.update_pnl_unrealised(dec!(52_000)),
            PnlUnrealisedUpdate::Updated
        );
        // 0.5 * (52_000 - 50_000) = 1_000, less exit fees estimated at 5 * (0.5 / 0.5).
        assert_eq!(position.pnl_unrealised, dec!(995));
    }

    /// A net rebate on entry is seeded as negative fees, as a fill carries one, and starts
    /// realised PnL above zero.
    #[test]
    fn seeded_entry_rebate_starts_realised_pnl_above_zero() {
        let instruments = seed_instruments();
        let state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(0.5)).with_fees_enter(dec!(-0.25))],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument(&InstrumentNameInternal::new(SPOT));
        let position = &spot.position.positions[&PositionId::NETTING];

        assert_eq!(position.fees_enter.fees, dec!(-0.25));
        assert_eq!(position.pnl_realised, dec!(0.25));
    }

    /// A seed serialised without `fees_enter`, `carry` or `orders_enter` still deserialises, with
    /// zeros and no orders.
    #[test]
    fn seed_without_fees_enter_carry_or_orders_enter_deserialises_with_defaults() {
        let seed = long_seed(SPOT, dec!(0.5));
        let mut json = serde_json::to_value(&seed).unwrap();
        let fields = json.as_object_mut().unwrap();
        for field in ["fees_enter", "carry", "orders_enter"] {
            fields
                .remove(field)
                .unwrap_or_else(|| panic!("a serialised seed holds {field}"));
        }

        let deserialised: PositionSeed = serde_json::from_value(json).unwrap();

        assert_eq!(deserialised.fees_enter, Decimal::ZERO);
        assert_eq!(deserialised.carry, Decimal::ZERO);
        assert!(deserialised.orders_enter.is_empty());
        assert_eq!(deserialised, seed);
    }

    /// A seed naming orders survives a serde round trip with them.
    #[test]
    fn seed_with_orders_enter_round_trips_through_serde() {
        let seed = long_seed(SPOT, dec!(0.5)).with_orders_enter(["a", "b"].map(OrderId::new));

        let json = serde_json::to_value(&seed).unwrap();
        let deserialised: PositionSeed = serde_json::from_value(json).unwrap();

        assert_eq!(deserialised.orders_enter, ["a", "b"].map(OrderId::new));
        assert_eq!(deserialised, seed);
    }

    /// The seeded orders reach the position's `orders_enter`, each once, in the order first given;
    /// a later call replaces an earlier one. The seed itself keeps what it was given, as a
    /// deserialised one would.
    #[test]
    fn seeded_orders_enter_reach_the_position_each_once_in_order() {
        let instruments = seed_instruments();
        let seed = long_seed(SPOT, dec!(0.5))
            .with_orders_enter([OrderId::new("stale")])
            .with_orders_enter(["b", "a", "b", "c", "a"].map(OrderId::new));
        assert_eq!(
            seed.orders_enter,
            ["b", "a", "b", "c", "a"].map(OrderId::new)
        );

        let state = try_build(&instruments, OmsMode::Netting, vec![seed]).unwrap();

        let spot = state
            .instruments
            .instrument(&InstrumentNameInternal::new(SPOT));
        let position = &spot.position.positions[&PositionId::NETTING];
        assert_eq!(position.orders_enter, ["b", "a", "c"].map(OrderId::new));
    }

    /// A seed given no orders names none.
    #[test]
    fn a_seed_names_no_order_by_default() {
        let instruments = seed_instruments();
        let state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(0.5))],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument(&InstrumentNameInternal::new(SPOT));
        assert!(
            spot.position.positions[&PositionId::NETTING]
                .orders_enter
                .is_empty()
        );
    }

    /// Seeded carry starts the position's carry, apart from realised PnL, and reaches the exit
    /// with the carry posted while the engine held it.
    #[test]
    fn seeded_carry_is_kept_apart_from_realised_pnl_and_reaches_the_exit() {
        let instruments = seed_instruments();
        let mut state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(0.5)).with_carry(dec!(-4))],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument_mut(&InstrumentNameInternal::new(SPOT));
        let quote = spot.instrument.underlying.quote;
        let position = spot
            .position
            .positions
            .get_mut(&PositionId::NETTING)
            .unwrap();
        assert_eq!(position.carry, dec!(-4));
        assert_eq!(position.pnl_realised, Decimal::ZERO);
        assert_eq!(
            position.apply_carry(CarrySlot::Quote, dec!(1.5), time(2_000)),
            CarryUpdate::Applied
        );

        let exited = spot
            .update_from_trade(&Trade::new(
                TradeId::new("close"),
                OrderId::new("close"),
                spot.key,
                StrategyId::new("strategy"),
                time(3_000),
                Side::Sell,
                dec!(52_000),
                dec!(0.5),
                None,
                AssetFees::new(quote, Decimal::ZERO, Some(Decimal::ZERO)),
            ))
            .exited
            .expect("a fill for the whole quantity exits the seeded position");

        assert_eq!(exited.pnl_realised, dec!(1_000));
        assert_eq!(exited.carry, dec!(-2.5));
        assert_eq!(exited.pnl_realised_net(), Ok(dec!(997.5)));
    }

    /// Closing a position seeded with entry fees nets them out of its realised PnL, together with
    /// the closing fill's own fees.
    #[test]
    fn seeded_entry_fees_are_netted_out_at_close() {
        let instruments = seed_instruments();
        let mut state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(0.5)).with_fees_enter(dec!(5))],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument_mut(&InstrumentNameInternal::new(SPOT));
        let quote = spot.instrument.underlying.quote;
        let exited = spot
            .update_from_trade(&Trade::new(
                TradeId::new("close"),
                OrderId::new("close"),
                spot.key,
                StrategyId::new("strategy"),
                time(3_000),
                Side::Sell,
                dec!(52_000),
                dec!(0.5),
                None,
                AssetFees::new(quote, dec!(3), Some(dec!(3))),
            ))
            .exited
            .expect("a fill for the whole quantity exits the seeded position");

        // 0.5 * (52_000 - 50_000) = 1_000, less 5 entry and 3 exit fees.
        assert_eq!(exited.pnl_realised, dec!(992));
        assert_eq!(
            exited.fees_enter,
            AssetFees::new(quote, dec!(5), Some(dec!(5)))
        );
        assert_eq!(
            exited.fees_exit,
            AssetFees::new(quote, dec!(3), Some(dec!(3)))
        );
    }

    /// Under Hedging, seeds occupy the slots they name, and `oms_mode` may be set after
    /// `positions`: the seeds are checked against the mode at build time.
    #[test]
    fn hedging_seeds_occupy_named_slots_whatever_the_call_order() {
        let instruments = seed_instruments();
        let state: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .positions([
                long_seed(SPOT, dec!(1)).with_position_id(PositionId::new("a")),
                long_seed(SPOT, dec!(2)).with_position_id(PositionId::new("b")),
            ])
            .oms_mode(OmsMode::Hedging)
            .try_build()
            .unwrap();

        let positions = &state
            .instruments
            .instrument(&InstrumentNameInternal::new(SPOT))
            .position
            .positions;
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[&PositionId::new("a")].quantity_abs, dec!(1));
        assert_eq!(positions[&PositionId::new("b")].quantity_abs, dec!(2));
    }

    /// Under Hedging, a fill for an order submitted with a seeded slot's `PositionId` reduces and
    /// then closes that slot, as the `PositionSeed::position_id` rustdoc promises.
    #[test]
    fn seeded_hedging_slot_is_reduced_and_closed_by_its_orders_fills() {
        let instruments = seed_instruments();
        let mut state = try_build(
            &instruments,
            OmsMode::Hedging,
            vec![
                long_seed(SPOT, dec!(3)).with_position_id(PositionId::new("a")),
                long_seed(SPOT, dec!(5)).with_position_id(PositionId::new("b")),
            ],
        )
        .unwrap();

        let spot = state
            .instruments
            .instrument_mut(&InstrumentNameInternal::new(SPOT));
        let (key, quote) = (spot.key, spot.instrument.underlying.quote);

        // Routing the engine records when an order is submitted with `position_id: "a"`
        // and acknowledged under exchange order id "close_a".
        let cid = ClientOrderId::new("close_a");
        spot.position_ids.insert(cid.clone(), PositionId::new("a"));
        spot.exchange_id_to_cid.insert(OrderId::new("close_a"), cid);

        let sell = |id: &str, quantity| {
            Trade::new(
                TradeId::new(id),
                OrderId::new("close_a"),
                key,
                StrategyId::new("strategy"),
                time(3_000),
                Side::Sell,
                dec!(52_000),
                quantity,
                None,
                AssetFees::new(quote, Decimal::ZERO, Some(Decimal::ZERO)),
            )
        };

        let first = sell("fill_1", dec!(1));
        assert!(spot.update_from_trade(&first).exited.is_none());
        assert_eq!(
            spot.position.positions[&PositionId::new("a")].quantity_abs,
            dec!(2)
        );

        let second = sell("fill_2", dec!(2));
        let exited = spot
            .update_from_trade(&second)
            .exited
            .expect("the remaining quantity closes slot a");
        assert_eq!(exited.position_id, PositionId::new("a"));
        assert_eq!(exited.pnl_realised, dec!(6_000));

        // Slot b is untouched.
        assert_eq!(spot.position.positions.len(), 1);
        assert_eq!(
            spot.position.positions[&PositionId::new("b")].quantity_abs,
            dec!(5)
        );
    }

    /// Naming the netting slot explicitly is the same as naming none.
    #[test]
    fn netting_seed_may_name_the_netting_slot() {
        let instruments = seed_instruments();
        let state = try_build(
            &instruments,
            OmsMode::Netting,
            vec![long_seed(SPOT, dec!(1)).with_position_id(PositionId::NETTING)],
        )
        .unwrap();

        assert!(
            state
                .instruments
                .instrument(&InstrumentNameInternal::new(SPOT))
                .position
                .positions
                .contains_key(&PositionId::NETTING)
        );
    }

    #[test]
    fn invalid_seeds_are_rejected() {
        let instruments = seed_instruments();
        let spot = InstrumentNameInternal::new(SPOT);
        let cases = [
            (
                OmsMode::Netting,
                vec![long_seed("unknown", dec!(1))],
                PositionSeedError::UnknownInstrument {
                    instrument: InstrumentNameInternal::new("unknown"),
                },
            ),
            (
                OmsMode::Netting,
                vec![long_seed(SPOT, Decimal::ZERO)],
                PositionSeedError::NonPositiveQuantity {
                    instrument: spot.clone(),
                    quantity_abs: Decimal::ZERO,
                },
            ),
            (
                OmsMode::Netting,
                vec![long_seed(SPOT, dec!(-1))],
                PositionSeedError::NonPositiveQuantity {
                    instrument: spot.clone(),
                    quantity_abs: dec!(-1),
                },
            ),
            (
                OmsMode::Netting,
                vec![long_seed(SPOT, dec!(1)), long_seed(SPOT, dec!(2))],
                PositionSeedError::DuplicateSlot {
                    instrument: spot.clone(),
                    position_id: PositionId::NETTING,
                },
            ),
            (
                OmsMode::Netting,
                vec![long_seed(SPOT, dec!(1)).with_position_id(PositionId::new("a"))],
                PositionSeedError::PositionIdInNetting {
                    instrument: spot.clone(),
                    position_id: PositionId::new("a"),
                },
            ),
            (
                OmsMode::Hedging,
                vec![long_seed(SPOT, dec!(1))],
                PositionSeedError::MissingPositionIdInHedging {
                    instrument: spot.clone(),
                },
            ),
            (
                OmsMode::Hedging,
                vec![
                    long_seed(SPOT, dec!(1)).with_position_id(PositionId::new("a")),
                    long_seed(SPOT, dec!(2)).with_position_id(PositionId::new("a")),
                ],
                PositionSeedError::DuplicateSlot {
                    instrument: spot.clone(),
                    position_id: PositionId::new("a"),
                },
            ),
            (
                OmsMode::Hedging,
                vec![
                    long_seed(SPOT, dec!(1))
                        .with_position_id(PositionId::new("a"))
                        .with_orders_enter(["x", "shared"].map(OrderId::new)),
                    long_seed(SPOT, dec!(2))
                        .with_position_id(PositionId::new("b"))
                        .with_orders_enter(["y", "shared"].map(OrderId::new)),
                ],
                PositionSeedError::DuplicateOrder {
                    instrument: spot.clone(),
                    order_id: OrderId::new("shared"),
                    position_id: PositionId::new("b"),
                    other_position_id: PositionId::new("a"),
                },
            ),
        ];

        for (oms_mode, seeds, expected) in cases {
            assert_eq!(
                try_build(&instruments, oms_mode, seeds).unwrap_err(),
                EngineStateBuildError::Position(expected)
            );
        }
    }

    fn balance(
        exchange: ExchangeId,
        asset: &str,
    ) -> Keyed<ExchangeAsset<AssetNameInternal>, Balance> {
        Keyed::new(
            ExchangeAsset::new(exchange, AssetNameInternal::new(asset)),
            Balance::new(dec!(2), dec!(1)),
        )
    }

    /// A balance for an indexed exchange asset reaches its asset state. One for an asset the
    /// instruments do not include, on a known exchange or an unknown one, is refused rather than
    /// panicking, and is checked before the positions.
    #[test]
    fn a_balance_for_an_unindexed_asset_is_refused() {
        let instruments = seed_instruments();
        let usdt = ExchangeAsset::new(ExchangeId::BinanceSpot, AssetNameInternal::new("usdt"));

        let state: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .balances([balance(ExchangeId::BinanceSpot, "usdt")])
            .try_build()
            .unwrap();
        assert_eq!(
            state.assets.asset(&usdt).balance.unwrap().value,
            Balance::new(dec!(2), dec!(1))
        );

        for (exchange, asset) in [
            (ExchangeId::BinanceSpot, "eth"),
            (ExchangeId::Kraken, "usdt"),
        ] {
            let refused = EngineState::builder(&instruments, (), |_| ())
                .balances([balance(exchange, asset)])
                .positions([long_seed("unknown", dec!(1))])
                .try_build::<()>()
                .map(|_| ());
            assert_eq!(
                refused,
                Err(EngineStateBuildError::UnknownBalanceAsset(
                    ExchangeAsset::new(exchange, AssetNameInternal::new(asset))
                ))
            );
        }
    }

    #[test]
    #[should_panic(expected = "failed to build EngineState: balance names asset eth on")]
    fn build_panics_on_a_balance_for_an_unindexed_asset() {
        let instruments = seed_instruments();
        let _: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .balances([balance(ExchangeId::BinanceSpot, "eth")])
            .build();
    }

    /// An order may open seeded positions on two instruments, as a charge on its loan names its
    /// instrument; and two hedging seeds on one instrument may name different orders.
    #[test]
    fn an_order_may_open_seeds_on_two_instruments() {
        let instruments = seed_instruments();
        let state = try_build(
            &instruments,
            OmsMode::Hedging,
            vec![
                long_seed(SPOT, dec!(1))
                    .with_position_id(PositionId::new("a"))
                    .with_orders_enter([OrderId::new("shared")]),
                long_seed(PERP, dec!(1))
                    .with_position_id(PositionId::new("a"))
                    .with_orders_enter([OrderId::new("shared")]),
                long_seed(SPOT, dec!(1))
                    .with_position_id(PositionId::new("b"))
                    .with_orders_enter([OrderId::new("other")]),
            ],
        )
        .unwrap();

        let positions = |name: &str| {
            &state
                .instruments
                .instrument(&InstrumentNameInternal::new(name))
                .position
                .positions
        };
        assert_eq!(positions(SPOT).len(), 2);
        assert_eq!(
            positions(PERP)[&PositionId::new("a")].orders_enter,
            [OrderId::new("shared")]
        );
    }

    #[test]
    #[should_panic(
        expected = "failed to build EngineState: position seed names unknown instrument"
    )]
    fn build_panics_on_an_invalid_seed() {
        let instruments = seed_instruments();
        let _: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ())
            .positions([long_seed("unknown", dec!(1))])
            .build();
    }

    /// A log written by [`capture_warnings`].
    #[derive(Clone, Default)]
    struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Capture `WARN` and above on this thread until the guard drops.
    fn capture_warnings() -> (CapturedLog, tracing::subscriber::DefaultGuard) {
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(subscriber))
    }

    /// A spot instrument on BTC/USDT named `name`, with a spec counting quantities in `spec`'s
    /// unit in steps of its decimal, or no spec for `None`.
    fn spot_with_step(
        name: &str,
        spec: Option<(OrderQuantityUnits<Asset>, Decimal)>,
    ) -> Instrument<ExchangeId, Asset> {
        use rustrade_instrument::instrument::spec::{
            InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice, InstrumentSpecQuantity,
        };
        let spec = spec.map(|(unit, step)| {
            InstrumentSpec::new(
                InstrumentSpecPrice::new(dec!(0.01), dec!(0.01)),
                InstrumentSpecQuantity::new(unit, step, step),
                InstrumentSpecNotional::new(Decimal::ZERO),
            )
        });
        Instrument::spot(
            ExchangeId::BinanceSpot,
            name,
            name.to_uppercase(),
            Underlying::new("btc", "usdt"),
            spec,
        )
    }

    /// Building the state warns once about each instrument whose spec gives no quantity step,
    /// with the reason and the asset the spec counts in by name, and not about an instrument with
    /// a step or with no spec.
    ///
    /// The capture is at WARN, so the DEBUG line for no spec is not asserted. It cannot be
    /// reliably: with this test's subscriber the only one registered, tracing computes a newly
    /// reached callsite's interest from the reaching thread's subscriber and caches it for every
    /// thread. The other tests here build states with spec-less instruments in parallel and with
    /// no subscriber, so the first of them to reach that callsite caches it as disabled.
    #[test]
    fn an_instrument_without_a_quantity_step_is_logged_once_at_build() {
        let instruments = IndexedInstruments::builder()
            .add_instrument(spot_with_step(
                "stepped",
                Some((OrderQuantityUnits::Base, dec!(0.01))),
            ))
            .add_instrument(spot_with_step(
                "in_quote",
                Some((OrderQuantityUnits::Quote, dec!(0.01))),
            ))
            .add_instrument(spot_with_step(
                "in_eth",
                Some((
                    OrderQuantityUnits::Asset(Asset::new_from_exchange("eth")),
                    dec!(0.01),
                )),
            ))
            .add_instrument(spot_with_step(
                "zero_step",
                Some((OrderQuantityUnits::Base, Decimal::ZERO)),
            ))
            .add_instrument(spot_with_step("no_spec", None))
            .build();

        let (log, guard) = capture_warnings();
        let _: EngineState<(), ()> = EngineState::builder(&instruments, (), |_| ()).build();
        drop(guard);

        let text = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
        let lines_for = |name: &str| {
            text.lines()
                .filter(|line| {
                    let field = format!("instrument={name}");
                    line.split_whitespace().any(|token| token == field)
                })
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let only_warning = |name: &str| {
            let lines = lines_for(name);
            assert_eq!(lines.len(), 1, "{name}: {text}");
            lines.into_iter().next().unwrap()
        };

        assert!(lines_for("stepped").is_empty(), "{text}");

        let in_quote = only_warning("in_quote");
        assert!(in_quote.contains("Quote"), "{in_quote}");
        assert!(!in_quote.contains("unit_asset"), "{in_quote}");

        let in_eth = only_warning("in_eth");
        assert!(in_eth.contains("unit_asset=eth"), "{in_eth}");

        let zero_step = only_warning("zero_step");
        assert!(
            zero_step.contains("increment 0 is not above zero"),
            "{zero_step}"
        );

        assert!(lines_for("no_spec").is_empty(), "{text}");
    }
}
