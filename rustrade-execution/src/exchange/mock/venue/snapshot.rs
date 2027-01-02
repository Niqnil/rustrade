//! A [`SimulatedVenue`]'s state as plain data, and the venue it restores.

use super::impact::ImpactWindow;
use super::price_window::PriceWindow;
use super::{
    NetPosition, SimulatedVenue, VenueRegime,
    config::{
        self, AssetSpelledTwice, ExpiryRuleUnplaceable, InvalidOrderRules, NotQuotedInCash,
        StockFeesInShares,
    },
    liquidation::LiquidationState,
    margin_call::StockCalls,
    split_undo::{AppliedActions, AppliedToInstrument},
};
use crate::{
    balance::MarginDetails,
    client::mock::MockExecutionConfig,
    exchange::mock::{
        account::{AccountState, AccountStateSnapshot, DuplicateSeededOrder},
        orders::LocatedShares,
    },
    margin::{SpotMarginKind, SpotMarginRegime},
    short_option::Collateral,
    slippage::Slippage,
    stored::FormatVersion,
};
use fnv::FnvHashMap;
use itertools::Itertools;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::name::AssetNameExchange,
    calendar::CalendarError,
    exchange::ExchangeId,
    instrument::{
        Instrument,
        kind::{
            InstrumentKind,
            option::{OptionKind, OptionSettlement},
        },
        name::InstrumentNameExchange,
    },
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::{
    collections::{BTreeSet, HashSet},
    hash::Hash,
};
use thiserror::Error;

/// Everything a [`SimulatedVenue`] has accumulated since it was built, as a value serde can write,
/// from which [`SimulatedVenue::from_snapshot`] builds a venue that carries on exactly as this one
/// would have.
///
/// Taken by [`SimulatedVenue::snapshot`]. When and where to keep one is the caller's choice.
///
/// # What it holds
/// - The account: every balance with its loan and unpaid interest, every open and held order with
///   what is held against it and its place in the queue, the orders that ended, and the trades.
/// - Which kind of margin account it is, if it is one. A restore into another kind is refused, but
///   for some snapshots of an earlier release: see [`VenueRestoreError::MarginKindMismatch`].
/// - The net position of each cash-settled instrument, with its entry price.
/// - The order, trade and cash-flow id sequences, so no id the venue mints after a restore repeats
///   one minted before it.
/// - The venue's clock: the latest instant it reached and the instant up to which it has charged
///   interest and holding costs.
/// - The debt it last reported, whether a liquidation is under way or a margin call outstanding,
///   the prices over the borrow price window, the volume and volatility over the
///   [market impact](crate::impact::MarketImpactConfig) window with what the account took of it,
///   and how far the slippage stream has drawn. A
///   restore whose cross margin configuration has no
///   [`SpotMarginLiquidation`](crate::margin::SpotMarginLiquidation) ends the liquidation and
///   drops the call.
/// - A US stock margin account's calls, when each falls due, and its positions at the last daily
///   cutoff. A restore whose configuration has no
///   [`MarginEnforcement`](crate::stock_margin::MarginEnforcement) drops them, and ends a
///   liquidation under way.
/// - The shares located for a short and not yet borrowed, whose locate has not lapsed.
/// - The id of every corporate action the venue applied to each instrument, so a restored venue
///   applies none of them again, what each equity's last split changed, for it to be undone, and
///   the strike each option a split restated took, which the restore gives the option
///   in place of the strike it is constructed with.
///
/// # What it does not hold
/// - **The configuration**, and the models set by builder methods (holding costs, margin interest,
///   a stock borrow model, a fill model, shortability, a session calendar): code, not data. Restore
///   with the configuration and models the venue ran with. A changed fee model or interest model
///   applies from the restore on. A changed session calendar applies to day orders accepted after
///   the restore: one the snapshot holds keeps the deadline it was given, which the snapshot
///   records.
/// - **The market**: what the venue last observed is stale by the time it is restored. A restored
///   venue holds no market until its driver feeds one, so it values and matches nothing before
///   then, as a fresh venue does not.
/// - **Warnings it gave once**, which a restored venue gives again.
///
/// # The time between the snapshot and the restore
/// A restored venue resumes from the instant recorded:
/// - **Interest and holding costs** are charged for every boundary after it, once its clock first
///   moves, as for a host that slept through them.
/// - **A resting order** is matched against the first market observed after the restore, as on
///   any observation. A price that crossed it and turned back while the venue was not running was
///   never observed, so the order did not fill.
///
/// # Versions
/// Carries a format [`version`](Self::version). In a self-describing format such as JSON, fields a
/// later release adds are read with defaults from an older snapshot. A change an older snapshot
/// cannot be read under raises the version, and [`SimulatedVenue::from_snapshot`] refuses a
/// version other than [`VERSION`](Self::VERSION).
///
/// A snapshot whose shape this release cannot parse fails in the deserialiser, before it reaches
/// the venue. Read one as a [`Stored`](crate::stored::Stored) snapshot to be told the version it
/// was written in instead.
///
/// `Ord` and `Hash` exist so it can sit in an engine output, which requires them, and are not a
/// meaningful ranking.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct SimulatedVenueSnapshot {
    version: u32,
    exchange: ExchangeId,
    regime: VenueRegime,
    /// Sorted.
    instruments: Vec<InstrumentNameExchange>,
    account: AccountStateSnapshot,
    /// Sorted by instrument.
    positions: Vec<(InstrumentNameExchange, NetPosition)>,
    order_sequence: u64,
    /// Written as a string: a number this wide does not survive every reader, such as a
    /// [`Stored`](crate::stored::Stored) snapshot read from JSON.
    #[serde(with = "u128_as_string")]
    order_id_start: u128,
    trade_sequence: u64,
    cash_flow_sequence: u64,
    time_exchange: Timestamp,
    accrued_through: Option<Timestamp>,
    /// Sorted by asset.
    reported_debt: Vec<(AssetNameExchange, MarginDetails)>,
    liquidation_under_way: bool,
    margin_called: bool,
    /// Sorted by instrument.
    borrow_prices: Vec<(InstrumentNameExchange, PriceWindow)>,
    slippage_draws: u64,
    checkpoint_sequence: u64,
    /// Sorted. Ids written before `corporate_actions_by_instrument` existed, which do not say which
    /// instrument each was applied to: the venue takes each as applied to every one, and carries
    /// it on here. Left out when empty, and read as empty when absent, so a snapshot of a venue
    /// that applied none reads and writes as it did before the field existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    corporate_actions_applied: Vec<SmolStr>,
    /// Sorted by instrument. The actions applied to each, and what its last split changed. Left
    /// out when empty, and read as empty when absent, as `corporate_actions_applied` is. A release
    /// from before the field ignores it, so it restores a venue that would apply each again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    corporate_actions_by_instrument: Vec<(InstrumentNameExchange, AppliedToInstrument)>,
    /// Sorted. The instruments that traded since the last split of their equity. Left out when
    /// empty, and read as empty when absent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    traded_since_split: Vec<InstrumentNameExchange>,
    /// Sorted by instrument. Left out when empty, and read as empty when absent, as
    /// `corporate_actions_applied` is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    restated_strikes: Vec<(InstrumentNameExchange, Decimal)>,
    /// Sorted. The options whose long the holder instructed to lapse. Left out when empty, and
    /// read as empty when absent, as `corporate_actions_applied` is. A release from before the
    /// field ignores it, so it restores such a snapshot with every instruction dropped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    lapse_instructed: Vec<InstrumentNameExchange>,
    /// Sorted by asset. The shares of each stock located and not yet borrowed. Left out when
    /// empty, and read as empty when absent, as `corporate_actions_applied` is. A release from
    /// before the field ignores it, so it charges the next short for a locate the account has.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    located: Vec<(AssetNameExchange, LocatedShares)>,
    /// A US stock margin account's calls, and its positions at the last daily cutoff. Left out
    /// when there are none, and read as none when absent, as `corporate_actions_applied` is.
    #[serde(default, skip_serializing_if = "StockCalls::is_empty")]
    stock_calls: StockCalls,
    /// Which margin rules the account followed. Left out for a cash account. Absent too from a
    /// margin account's snapshot written before the field existed, which does not say. A release
    /// from before the field ignores it, so it restores a snapshot that has it into either kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    margin_kind: Option<SpotMarginKind>,
    /// Sorted by instrument. What the venue measured to price a taker's size. Left out when empty,
    /// and read as empty when absent, as `corporate_actions_applied` is. A release from before the
    /// field ignores it, and charges no impact.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    impact_windows: Vec<(InstrumentNameExchange, ImpactWindow)>,
}

impl SimulatedVenueSnapshot {
    /// The format version this release writes, and the only one it restores.
    pub const VERSION: u32 = 1;

    /// The format version this snapshot was written in.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// The exchange the venue simulated.
    pub fn exchange(&self) -> ExchangeId {
        self.exchange
    }

    /// The venue's price source, which the restored venue keeps.
    pub fn regime(&self) -> VenueRegime {
        self.regime
    }

    /// The latest instant the venue's clock had reached.
    pub fn time_exchange(&self) -> Timestamp {
        self.time_exchange
    }

    /// The net position of each cash-settled instrument the venue held one in, in contracts:
    /// positive long, negative short. A flat instrument is not listed, nor is a spot holding, which
    /// the venue holds as an asset balance.
    pub fn positions(&self) -> impl Iterator<Item = (&InstrumentNameExchange, Decimal)> + '_ {
        self.positions
            .iter()
            .map(|(instrument, position)| (instrument, position.quantity))
    }

    /// The instant up to which the venue had charged every interest and holding-cost boundary, or
    /// `None` if its clock had never moved.
    pub fn accrued_through(&self) -> Option<Timestamp> {
        self.accrued_through
    }
}

/// A [`SimulatedVenueSnapshot`] taken at one point in the venue's account stream, and sent on it as
/// an [`AccountEventKind::VenueCheckpoint`](crate::AccountEventKind::VenueCheckpoint): every event
/// the venue sent before it is in the snapshot, and none sent after it.
///
/// Made by [`SimulatedVenue::checkpoint`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct VenueCheckpoint {
    /// Numbers the venue's checkpoints from one, counting across restores, so a caller can tell
    /// the checkpoint it asked for from an earlier one.
    pub id: u64,
    /// The venue's state at this point in its stream.
    pub snapshot: SimulatedVenueSnapshot,
}

/// Why [`SimulatedVenue::from_snapshot`] refused a [`SimulatedVenueSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum VenueRestoreError {
    /// The snapshot was written in a format version this release does not read.
    #[error("venue snapshot is format version {found}; this release reads version {supported}")]
    UnsupportedVersion { found: u32, supported: u32 },

    /// The snapshot is of another exchange than the configuration.
    #[error("venue snapshot is of {snapshot}, but the configuration simulates {config}")]
    ExchangeMismatch {
        snapshot: ExchangeId,
        config: ExchangeId,
    },

    /// The snapshot's venue traded other instruments than the venue being restored.
    #[error(
        "venue snapshot traded other instruments than the venue being restored: only in the \
         snapshot {only_in_snapshot:?}, only in the venue {only_in_venue:?}"
    )]
    InstrumentsMismatch {
        only_in_snapshot: Vec<InstrumentNameExchange>,
        only_in_venue: Vec<InstrumentNameExchange>,
    },

    /// The snapshot names an instrument it does not list among those it traded.
    #[error("venue snapshot names {0}, which it does not list among its instruments")]
    UnknownInstrument(InstrumentNameExchange),

    /// The snapshot was of a margin account and the configuration lends nothing, or the other way
    /// round.
    #[error(
        "venue snapshot is of a {} account, but the configuration {}",
        if *snapshot_margin { "margin" } else { "cash" },
        if *snapshot_margin { "sets no spot_margin" } else { "sets spot_margin" }
    )]
    MarginMismatch { snapshot_margin: bool },

    /// The snapshot was of a margin account of another kind than the configuration sets, whose
    /// liquidation and margin calls mean nothing under the configured rules.
    ///
    /// A snapshot written by 0.26.0 or earlier does not record its kind. One that holds the calls or
    /// positions a US stock margin account with a
    /// [`MarginEnforcement`](crate::stock_margin::MarginEnforcement) records, usually from when its
    /// clock first moves, is taken to be of that kind; any other is restored unchecked.
    #[error(
        "venue snapshot is of a {snapshot} account, but the configuration sets a {config} account"
    )]
    MarginKindMismatch {
        snapshot: SpotMarginKind,
        config: SpotMarginKind,
    },

    /// The snapshot lists one order id twice.
    #[error(transparent)]
    DuplicateOrder(#[from] DuplicateSeededOrder),

    /// The snapshot lists one instrument twice among its positions, its borrow price windows, its
    /// market impact windows, or the strikes splits restated.
    #[error("venue snapshot lists {0} twice")]
    DuplicateInstrument(InstrumentNameExchange),

    /// The snapshot lists one asset twice among its balances, or among the debt it last reported.
    #[error("venue snapshot lists {0} twice")]
    DuplicateAsset(AssetNameExchange),

    /// The snapshot records a strike a split restated, or an option a split adjusted, for an
    /// instrument that is not an option.
    /// A snapshot the venue wrote never does.
    #[error("venue snapshot records a restated strike for {0}, which is not an option")]
    RestatedStrikeOfNonOption(InstrumentNameExchange),

    /// The snapshot holds a short position in a cash-settled call, which nothing in a cash account
    /// secures, so the venue never holds one.
    #[error(
        "venue snapshot holds the cash-settled call {0} short, which SimulatedVenue never holds"
    )]
    OptionShortUnsecurable(InstrumentNameExchange),

    /// The snapshot records a lapse instruction for an instrument it holds no long option position
    /// in. A snapshot the venue wrote never does: an instruction leaves a position that closes.
    #[error(
        "venue snapshot records a lapse instruction for {0}, which is not a long option position"
    )]
    LapseWithoutLong(InstrumentNameExchange),

    /// The snapshot's balances do not hold the collateral its short options secure: what an
    /// asset's balance holds, net of what its open orders reserve, is less than that collateral.
    /// A snapshot the venue wrote always holds it.
    #[error(
        "venue snapshot's short options secure {required} {asset}, but its balance holds only \
         {held} beyond what its open orders reserve"
    )]
    OptionCollateralNotHeld {
        asset: AssetNameExchange,
        required: Decimal,
        held: Decimal,
    },

    /// The snapshot's balances, `instruments` and the configuration spell one asset two ways.
    #[error(transparent)]
    AssetSpelledTwice(#[from] AssetSpelledTwice),

    /// The configuration's session calendar for a day limit order's instrument, its
    /// [`sessions`](MockExecutionConfig::sessions) or an entry of its
    /// [`session_overrides`](MockExecutionConfig::session_overrides), cannot place the close of
    /// the order, which the snapshot holds with no deadline of its own: one seeded through a
    /// configured `initial_state` rather than accepted by the venue.
    #[error("venue snapshot holds a day order whose session close cannot be placed: {0}")]
    SessionCalendar(#[source] CalendarError),

    /// The anchor of one of the configuration's expiry-day rules, its
    /// [`expiry_sell_out`](MockExecutionConfig::expiry_sell_out),
    /// [`expiry_day_cutoff`](MockExecutionConfig::expiry_day_cutoff) or
    /// [`lapse_deadline`](MockExecutionConfig::lapse_deadline), cannot place the rule for an
    /// option the venue lists, as [`try_new`](SimulatedVenue::try_new) refuses.
    #[error(transparent)]
    ExpiryRule(#[from] ExpiryRuleUnplaceable),

    /// An entry of the configuration's [`order_rules`](MockExecutionConfig::order_rules) cannot
    /// be enforced as given, as [`try_new`](SimulatedVenue::try_new) refuses.
    #[error(transparent)]
    OrderRules(#[from] InvalidOrderRules),

    /// An instrument is not quoted in the cash of the configuration's US stock margin account, as
    /// [`try_new`](SimulatedVenue::try_new) refuses.
    #[error(transparent)]
    NotQuotedInCash(#[from] NotQuotedInCash),

    /// The configuration's US stock margin account would be charged fees in shares, as
    /// [`try_new`](SimulatedVenue::try_new) refuses.
    #[error(transparent)]
    StockFeesInShares(#[from] StockFeesInShares),
}

impl FormatVersion for SimulatedVenueSnapshot {
    // The inherent constant: an inherent item takes priority over the trait's, so this does not
    // refer to itself.
    const VERSION: u32 = Self::VERSION;

    fn format_version(&self) -> u32 {
        self.version
    }
}

/// A `u128` written as a decimal string.
mod u128_as_string {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(value: &u128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<u128, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        text.parse().map_err(D::Error::custom)
    }
}

/// The first item `items` yields that an earlier one equals.
fn first_repeat<'a, T: Eq + Hash + 'a>(items: impl IntoIterator<Item = &'a T>) -> Option<&'a T> {
    let mut seen = HashSet::new();
    items.into_iter().find(|item| !seen.insert(*item))
}

impl SimulatedVenue {
    /// This venue's state as plain data: see [`SimulatedVenueSnapshot`].
    ///
    /// Taken between inputs, so it reflects every input applied so far and nothing of the next.
    pub fn snapshot(&self) -> SimulatedVenueSnapshot {
        SimulatedVenueSnapshot {
            version: SimulatedVenueSnapshot::VERSION,
            exchange: self.exchange,
            regime: self.regime,
            instruments: self.instruments.keys().cloned().sorted_unstable().collect(),
            account: self.account.snapshot(),
            positions: self
                .positions
                .iter()
                .map(|(instrument, position)| (instrument.clone(), *position))
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .collect(),
            order_sequence: self.order_sequence,
            order_id_start: self.order_id_start,
            trade_sequence: self.trade_sequence,
            cash_flow_sequence: self.cash_flow_sequence,
            time_exchange: self.time_exchange_latest,
            accrued_through: self.accrued_through,
            reported_debt: self
                .reported_debt
                .iter()
                .map(|(asset, debt)| (asset.clone(), *debt))
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .collect(),
            liquidation_under_way: self.liquidation.under_way(),
            margin_called: self.liquidation.margin_called(),
            stock_calls: self.stock_calls.clone(),
            margin_kind: self.spot_margin.as_ref().map(SpotMarginRegime::kind),
            borrow_prices: self
                .borrow_prices
                .iter()
                .map(|(instrument, window)| (instrument.clone(), window.clone()))
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .collect(),
            impact_windows: self
                .impact
                .iter()
                .flat_map(|impact| impact.windows())
                .map(|(instrument, window)| (instrument.clone(), window.clone()))
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .collect(),
            slippage_draws: self.slippage.draws(),
            checkpoint_sequence: self.checkpoint_sequence,
            corporate_actions_applied: self.actions.unattributed(),
            corporate_actions_by_instrument: self.actions.by_instrument(),
            traded_since_split: self.actions.traded(),
            restated_strikes: self
                .restated_strikes
                .iter()
                .map(|(option, strike)| (option.clone(), *strike))
                .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
                .collect(),
            lapse_instructed: self
                .lapse_instructed
                .iter()
                .cloned()
                .sorted_unstable()
                .collect(),
            located: self
                .located
                .iter()
                .filter_map(|(asset, unused)| {
                    let unused = LocatedShares::live(Some(*unused), self.time_exchange_latest)?;
                    Some((asset.clone(), unused))
                })
                .collect(),
        }
    }

    /// This venue's state, numbered as its next checkpoint: see [`VenueCheckpoint`].
    ///
    /// A driver sends it as an
    /// [`AccountEventKind::VenueCheckpoint`](crate::AccountEventKind::VenueCheckpoint) in order
    /// with the venue's other output, so whoever applies the stream up to it holds what the
    /// snapshot holds.
    pub fn checkpoint(&mut self) -> VenueCheckpoint {
        self.checkpoint_sequence += 1;
        VenueCheckpoint {
            id: self.checkpoint_sequence,
            snapshot: self.snapshot(),
        }
    }

    /// Checks that each asset's balance holds the collateral this venue's short options secure,
    /// beyond what its open orders reserve. A balance holds `total − free`; the collateral itself
    /// is derived from the positions, so it is not stored, and a snapshot whose balances do not
    /// hold it would let an assignment spend balance the account never set aside.
    ///
    /// A lower bound: anything else a hand-edited snapshot holds out of `free` counts towards the
    /// collateral too. A snapshot this venue wrote holds exactly its orders' reservations and
    /// the collateral.
    fn check_collateral_held(&self) -> Result<(), VenueRestoreError> {
        let mut required: FnvHashMap<AssetNameExchange, Decimal> = FnvHashMap::default();
        for Collateral { asset, amount } in self
            .positions
            .keys()
            .filter_map(|name| self.collateral_held(name))
        {
            *required.entry(asset).or_default() += amount;
        }
        let mut reserved: FnvHashMap<AssetNameExchange, Decimal> = FnvHashMap::default();
        for entry in self.account.orders().entries() {
            if let Some(reservation) = entry.resting.reservation {
                *reserved.entry(reservation.asset).or_default() += reservation.amount;
            }
        }
        for (asset, required) in required.into_iter().sorted() {
            let held = self
                .account
                .balances()
                .find(|balance| balance.asset == asset)
                .map_or(Decimal::ZERO, |balance| {
                    balance.balance.total - balance.balance.free
                })
                - reserved.get(&asset).copied().unwrap_or_default();
            if held < required {
                return Err(VenueRestoreError::OptionCollateralNotHeld {
                    asset,
                    required,
                    held,
                });
            }
        }
        Ok(())
    }

    /// The venue `snapshot` was taken of, configured by `config` and trading `instruments`, which
    /// carries on exactly as that venue would have: see [`SimulatedVenueSnapshot`] for what it
    /// restores and what happens to the time in between.
    ///
    /// Takes the regime the snapshot's venue had; a driver checks [`regime`](Self::regime) is the
    /// one it drives. `config.initial_state` is not read: the snapshot's account replaces it. Add
    /// the models the venue ran with through the same builder methods as a fresh venue, such as
    /// [`with_margin_interest`](Self::with_margin_interest), which then charge from the recorded
    /// instant.
    ///
    /// The snapshot holds no configuration, so the restored venue checks orders against
    /// `config`'s [`order_rules`](MockExecutionConfig::order_rules), whatever the snapshot's venue
    /// checked them against.
    ///
    /// # Errors
    /// - [`VenueRestoreError::UnsupportedVersion`] for a snapshot in another format version.
    /// - [`VenueRestoreError::ExchangeMismatch`] if `config` simulates another exchange.
    /// - [`VenueRestoreError::InstrumentsMismatch`] unless `instruments` are exactly the ones the
    ///   snapshot's venue traded.
    /// - [`VenueRestoreError::UnknownInstrument`] if the snapshot names an instrument it does not
    ///   list.
    /// - [`VenueRestoreError::MarginMismatch`] if the snapshot is of a margin account and `config`
    ///   sets no `spot_margin`, or the other way round.
    /// - [`VenueRestoreError::MarginKindMismatch`] if `config` sets another kind of margin account
    ///   than the snapshot is of, where the snapshot shows its kind.
    /// - [`VenueRestoreError::DuplicateOrder`] if the snapshot lists one order id twice among its
    ///   open orders, or among its cancelled, filled, expired or refused ones.
    /// - [`VenueRestoreError::DuplicateInstrument`] or [`VenueRestoreError::DuplicateAsset`] if it
    ///   lists one instrument or asset twice in a list that holds each once.
    /// - [`VenueRestoreError::RestatedStrikeOfNonOption`] if it records a restated strike, or a
    ///   split's adjustment, for an instrument that is not an option.
    /// - [`VenueRestoreError::OptionShortUnsecurable`] if it holds a short cash-settled call.
    /// - [`VenueRestoreError::OptionCollateralNotHeld`] if its balances do not hold the collateral
    ///   its short options secure.
    /// - [`VenueRestoreError::AssetSpelledTwice`] if its balances, `instruments` and `config`
    ///   spell one asset two ways, as [`try_new`](Self::try_new) refuses.
    /// - [`VenueRestoreError::SessionCalendar`] if `config`'s session close for its instrument
    ///   cannot place the close of a day limit order the snapshot holds with no deadline of its
    ///   own.
    /// - [`VenueRestoreError::ExpiryRule`] if `config`'s expiry sell-out or expiry-day cutoff
    ///   cannot be placed for an option, as [`try_new`](Self::try_new) refuses.
    /// - [`VenueRestoreError::OrderRules`] if `config`'s order rules cannot be enforced, as
    ///   [`try_new`](Self::try_new) refuses.
    /// - [`VenueRestoreError::NotQuotedInCash`] if `config` sets a US stock margin account and an
    ///   instrument is not quoted in its cash.
    /// - [`VenueRestoreError::StockFeesInShares`] if `config` sets a US stock margin account that
    ///   would be charged fees in shares.
    ///
    /// # Cost
    /// The slippage stream is resumed by drawing again every value the snapshot's venue drew, one
    /// per fill it slipped, so a restore takes time in proportion to the snapshot's fills. A
    /// snapshot is trusted input: one edited to claim a vast number of draws restores as slowly.
    pub fn from_snapshot(
        config: &MockExecutionConfig,
        mut instruments: FnvHashMap<
            InstrumentNameExchange,
            Instrument<ExchangeId, AssetNameExchange>,
        >,
        snapshot: SimulatedVenueSnapshot,
    ) -> Result<Self, VenueRestoreError> {
        if snapshot.version != SimulatedVenueSnapshot::VERSION {
            return Err(VenueRestoreError::UnsupportedVersion {
                found: snapshot.version,
                supported: SimulatedVenueSnapshot::VERSION,
            });
        }
        if snapshot.exchange != config.mocked_exchange {
            return Err(VenueRestoreError::ExchangeMismatch {
                snapshot: snapshot.exchange,
                config: config.mocked_exchange,
            });
        }

        let listed = snapshot.instruments.iter().collect::<BTreeSet<_>>();
        let trading = instruments.keys().collect::<BTreeSet<_>>();
        if listed != trading {
            return Err(VenueRestoreError::InstrumentsMismatch {
                only_in_snapshot: listed
                    .difference(&trading)
                    .map(|&name| name.clone())
                    .collect(),
                only_in_venue: trading
                    .difference(&listed)
                    .map(|&name| name.clone())
                    .collect(),
            });
        }
        if let Some(unknown) = snapshot
            .account
            .instruments()
            .chain(snapshot.positions.iter().map(|(instrument, _)| instrument))
            .chain(
                snapshot
                    .borrow_prices
                    .iter()
                    .map(|(instrument, _)| instrument),
            )
            .chain(
                snapshot
                    .impact_windows
                    .iter()
                    .map(|(instrument, _)| instrument),
            )
            .chain(
                snapshot
                    .restated_strikes
                    .iter()
                    .map(|(instrument, _)| instrument),
            )
            .chain(&snapshot.lapse_instructed)
            .chain(snapshot.corporate_actions_by_instrument.iter().flat_map(
                |(instrument, applied)| std::iter::once(instrument).chain(applied.options()),
            ))
            .chain(&snapshot.traded_since_split)
            .find(|instrument| !instruments.contains_key(*instrument))
        {
            return Err(VenueRestoreError::UnknownInstrument(unknown.clone()));
        }
        // Each list below becomes a map, which would keep one of two entries and drop the other.
        if let Some(repeat) = first_repeat(snapshot.positions.iter().map(|(name, _)| name))
            .or_else(|| first_repeat(snapshot.borrow_prices.iter().map(|(name, _)| name)))
            .or_else(|| first_repeat(snapshot.impact_windows.iter().map(|(name, _)| name)))
            .or_else(|| first_repeat(snapshot.restated_strikes.iter().map(|(name, _)| name)))
            .or_else(|| first_repeat(&snapshot.lapse_instructed))
            .or_else(|| {
                let applied = &snapshot.corporate_actions_by_instrument;
                first_repeat(applied.iter().map(|(name, _)| name))
            })
        {
            return Err(VenueRestoreError::DuplicateInstrument(repeat.clone()));
        }
        // Before anything reads a strike: the collateral check below, and the venue's own
        // valuation and settlement once it runs.
        for (option, strike) in &snapshot.restated_strikes {
            let Some(listed) = instruments.get_mut(option) else {
                unreachable!(
                    "checked above that the venue lists {option}, which the snapshot names"
                );
            };
            let InstrumentKind::Option(contract) = &mut listed.kind else {
                return Err(VenueRestoreError::RestatedStrikeOfNonOption(option.clone()));
            };
            contract.strike = *strike;
        }
        // An undo puts back the strike and the collateral of each.
        let adjusted = snapshot
            .corporate_actions_by_instrument
            .iter()
            .flat_map(|(_, applied)| applied.options());
        for option in adjusted {
            if !matches!(instruments[option].kind, InstrumentKind::Option(_)) {
                return Err(VenueRestoreError::RestatedStrikeOfNonOption(option.clone()));
            }
        }
        if let Some(repeat) = first_repeat(snapshot.account.balance_assets())
            .or_else(|| first_repeat(snapshot.reported_debt.iter().map(|(asset, _)| asset)))
            .or_else(|| first_repeat(snapshot.located.iter().map(|(asset, _)| asset)))
        {
            return Err(VenueRestoreError::DuplicateAsset(repeat.clone()));
        }
        config::check_spellings(config::configured_asset_names(
            config,
            &instruments,
            snapshot
                .account
                .balance_assets()
                .chain(snapshot.reported_debt.iter().map(|(asset, _)| asset)),
        ))?;
        config::check_order_rules(&config.order_rules, &instruments)?;
        config::check_stocks_quoted_in_cash(config, &instruments)?;
        config::check_stock_fees_in_cash(config)?;
        if let Some((short, _)) = snapshot.positions.iter().find(|(name, position)| {
            matches!(
                &instruments[name].kind,
                InstrumentKind::Option(contract)
                    if contract.kind == OptionKind::Call
                        && contract.settlement == OptionSettlement::Cash
            ) && position.quantity < Decimal::ZERO
        }) {
            return Err(VenueRestoreError::OptionShortUnsecurable(short.clone()));
        }
        // An instruction lives only on a long option position, and leaves it when it closes.
        if let Some(stray) = snapshot.lapse_instructed.iter().find(|name| {
            !matches!(instruments[*name].kind, InstrumentKind::Option(_))
                || !snapshot
                    .positions
                    .iter()
                    .any(|(held, position)| held == *name && position.is_long())
        }) {
            return Err(VenueRestoreError::LapseWithoutLong(stray.clone()));
        }
        if snapshot.account.margin() != config.spot_margin.is_some() {
            return Err(VenueRestoreError::MarginMismatch {
                snapshot_margin: snapshot.account.margin(),
            });
        }
        if let Some(config) = config.spot_margin.as_ref().map(SpotMarginRegime::kind) {
            // Only a US stock margin account records calls, or positions to measure trades from.
            let recorded = snapshot
                .margin_kind
                .or((!snapshot.stock_calls.is_empty()).then_some(SpotMarginKind::UsEquity));
            if let Some(snapshot) = recorded
                && snapshot != config
            {
                return Err(VenueRestoreError::MarginKindMismatch { snapshot, config });
            }
        }

        let SimulatedVenueSnapshot {
            version: _,
            exchange: _,
            regime,
            instruments: _,
            account,
            positions,
            order_sequence,
            order_id_start,
            trade_sequence,
            cash_flow_sequence,
            time_exchange,
            accrued_through,
            reported_debt,
            liquidation_under_way,
            margin_called,
            borrow_prices,
            slippage_draws,
            checkpoint_sequence,
            corporate_actions_applied,
            corporate_actions_by_instrument,
            traded_since_split,
            restated_strikes,
            lapse_instructed,
            located,
            stock_calls,
            margin_kind: _,
            impact_windows,
        } = snapshot;

        let mut venue = Self::assemble(
            config,
            instruments,
            regime,
            AccountState::from_snapshot(account)?,
            positions.into_iter().collect(),
            order_id_start,
            reported_debt.into_iter().collect(),
        );
        venue.order_sequence = order_sequence;
        venue.trade_sequence = trade_sequence;
        venue.cash_flow_sequence = cash_flow_sequence;
        // A snapshot written before a market tick moved the request clock can hold it behind the
        // instant reached; restored at that instant, as the next input would set it.
        venue.time_exchange_latest =
            accrued_through.map_or(time_exchange, |reached| reached.max(time_exchange));
        venue.accrued_through = accrued_through;
        // Nothing would ever end a liquidation, or restore a call, the configuration no longer has.
        let enforced = match &config.spot_margin {
            Some(SpotMarginRegime::Cross(margin)) => margin.liquidation().is_some(),
            Some(SpotMarginRegime::UsEquity(margin)) => margin.enforcement().is_some(),
            None => false,
        };
        if enforced {
            venue.liquidation = LiquidationState::restored(liquidation_under_way, margin_called);
            venue.stock_calls = stock_calls;
        }
        // A window the configuration no longer sets would never be read or trimmed.
        if config
            .spot_margin
            .as_ref()
            .and_then(SpotMarginRegime::cross)
            .is_some_and(|margin| margin.borrow_price_window().is_some())
        {
            venue.borrow_prices = borrow_prices.into_iter().collect();
        } else if !borrow_prices.is_empty() {
            tracing::warn!(
                exchange = %config.mocked_exchange,
                windows = borrow_prices.len(),
                "restored venue drops the borrow price windows of its snapshot: the configuration \
                 sets no borrow price window"
            );
        }
        // One of another length than the snapshot's fills, or lets go, as it next counts a step.
        match &mut venue.impact {
            Some(impact) => impact.restore(impact_windows),
            None if !impact_windows.is_empty() => tracing::warn!(
                exchange = %config.mocked_exchange,
                windows = impact_windows.len(),
                "restored venue drops the market impact windows of its snapshot: the \
                 configuration sets no market impact"
            ),
            None => {}
        }
        venue.check_collateral_held()?;
        venue
            .resolve_seeded_deadlines()
            .map_err(VenueRestoreError::SessionCalendar)?;
        venue.resolve_expiry_rules()?;
        venue.slippage = Slippage::resumed(config.slippage, slippage_draws);
        venue.checkpoint_sequence = checkpoint_sequence;
        venue.actions = AppliedActions::restored(
            corporate_actions_applied,
            corporate_actions_by_instrument,
            traded_since_split,
        );
        venue.restated_strikes = restated_strikes.into_iter().collect();
        venue.lapse_instructed = lapse_instructed.into_iter().collect();
        venue.located = located.into_iter().collect();
        venue.refresh_next_charge();
        venue.refresh_next_loan_charge();
        venue.refresh_next_option_expiry();
        venue.refresh_next_sell_out();
        venue.refresh_next_margin_cutoff();
        // An option the snapshot still holds past its expiry was waiting for a price to settle at,
        // so it waits again. Rebuilt rather than stored: it is exactly those positions.
        venue.expiry_pending = venue
            .option_expiries
            .iter()
            .take_while(|(expiry, _)| accrued_through.is_some_and(|reached| *expiry <= reached))
            .filter(|(_, name)| venue.positions.contains_key(name))
            .map(|(_, name)| name.clone())
            .collect();
        Ok(venue)
    }
}
