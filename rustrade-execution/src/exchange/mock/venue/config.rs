//! Why [`SimulatedVenue::try_new`](super::SimulatedVenue::try_new) refuses a configuration, and
//! the check that a venue's configuration spells each asset one way.

use crate::{
    client::mock::MockExecutionConfig,
    exchange::mock::account::DuplicateSeededOrder,
    expiry::ExpiryAnchorError,
    fee::SpotFeeAsset,
    margin::SpotMarginRegime,
    rules::{OrderRules, OrderRulesField},
};
use fnv::FnvHashMap;
use itertools::Itertools;
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::{SameAsset, name::AssetNameExchange},
    calendar::CalendarError,
    exchange::ExchangeId,
    instrument::{Instrument, name::InstrumentNameExchange},
};
use std::{collections::BTreeMap, fmt};
use thiserror::Error;

/// Why [`SimulatedVenue::try_new`](super::SimulatedVenue::try_new) or
/// [`SimulatedVenue::try_new_market_driven`](super::SimulatedVenue::try_new_market_driven) refused
/// its configuration.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum VenueConfigError {
    /// The configuration spells one asset two ways.
    #[error(transparent)]
    AssetSpelledTwice(#[from] AssetSpelledTwice),

    /// `initial_state` lists one client order id more than once among its open and cancelled
    /// orders.
    #[error(transparent)]
    DuplicateOrder(#[from] DuplicateSeededOrder),

    /// `initial_state` reports an open CFD or option position with no entry price. Closing it
    /// credits margin and realised PnL computed from the entry: see the caller obligations on
    /// [`SimulatedVenue`](super::SimulatedVenue).
    #[error(
        "initial_state reports an open position in {0} with no entry price, so the margin and \
         PnL its close would credit cannot be computed"
    )]
    PositionWithoutEntry(InstrumentNameExchange),

    /// `initial_state` reports a short position in a cash-settled call, which nothing in a cash
    /// account secures. See `# How an option is accounted` on
    /// [`SimulatedVenue`](super::SimulatedVenue).
    #[error(
        "initial_state reports a short position in the cash-settled call {0}, which nothing in a \
         cash account secures"
    )]
    OptionShortUnsecurable(InstrumentNameExchange),

    /// `initial_state` reports a short option position whose collateral asset it holds no
    /// balance of.
    #[error(
        "initial_state reports a short position of {quantity} in the option {instrument}, whose \
         collateral of {amount} {asset} it holds no balance of"
    )]
    OptionCollateralNotHeld {
        /// The option.
        instrument: InstrumentNameExchange,
        /// The position, negative.
        quantity: Decimal,
        /// The asset its collateral is in.
        asset: AssetNameExchange,
        /// The collateral the position secures.
        amount: Decimal,
    },

    /// `initial_state` reports a short option position whose collateral its seeded free balance
    /// does not cover.
    #[error(
        "initial_state reports a short position of {quantity} in the option {instrument}, whose \
         collateral of {amount} {asset} the seeded free balance of {free} does not cover"
    )]
    OptionCollateralNotCovered {
        /// The option.
        instrument: InstrumentNameExchange,
        /// The position, negative.
        quantity: Decimal,
        /// The asset its collateral is in.
        asset: AssetNameExchange,
        /// The collateral the position secures.
        amount: Decimal,
        /// What the seeded balance of `asset` holds free, less than `amount`.
        free: Decimal,
    },

    /// The session calendar of a day limit order's instrument, from
    /// [`MockExecutionConfig::sessions`] or an entry of
    /// [`MockExecutionConfig::session_overrides`], cannot place the close of the order, seeded in
    /// `initial_state`.
    #[error(
        "the instrument's session close cannot place the close of a day order seeded in \
         initial_state: {0}"
    )]
    SessionCalendar(#[source] CalendarError),

    /// The anchor of an expiry-day rule, [`MockExecutionConfig::expiry_sell_out`],
    /// [`MockExecutionConfig::expiry_day_cutoff`] or [`MockExecutionConfig::lapse_deadline`],
    /// cannot place the rule for an option the venue lists.
    #[error(transparent)]
    ExpiryRule(#[from] ExpiryRuleUnplaceable),

    /// An entry of [`MockExecutionConfig::order_rules`] cannot be enforced as given.
    #[error(transparent)]
    OrderRules(#[from] InvalidOrderRules),

    /// An instrument is not quoted in the cash of a US stock margin account.
    #[error(transparent)]
    NotQuotedInCash(#[from] NotQuotedInCash),

    /// A US stock margin account would be charged fees in shares.
    #[error(transparent)]
    StockFeesInShares(#[from] StockFeesInShares),
}

/// An instrument quoted in another asset than the
/// [`valuation_asset`](crate::stock_margin::UsEquityMarginConfig::valuation_asset) of the US stock
/// margin account trading it, which would take the quote asset for a stock. The first by name is
/// reported.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "{instrument} is quoted in {quote}, but the US stock margin account holds its cash in {cash}"
)]
#[non_exhaustive]
pub struct NotQuotedInCash {
    /// The instrument.
    pub instrument: InstrumentNameExchange,
    /// What it is quoted in.
    pub quote: AssetNameExchange,
    /// The account's cash.
    pub cash: AssetNameExchange,
}

/// A US stock margin account under [`SpotFeeAsset::Received`], which takes a buy's fee out of the
/// shares it receives. A US stock broker charges in cash, and an account charged in shares could
/// never close a short exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(
    "the US stock margin account pays its fees in cash, but spot_fee_asset takes a buy's fee out \
     of the shares it receives"
)]
#[non_exhaustive]
pub struct StockFeesInShares;

/// Refuses a US stock margin account charged its fees in the shares it buys.
pub(super) fn check_stock_fees_in_cash(
    config: &MockExecutionConfig,
) -> Result<(), StockFeesInShares> {
    let stocks = config
        .spot_margin
        .as_ref()
        .and_then(SpotMarginRegime::us_equity)
        .is_some();
    match stocks && config.spot_fee_asset == SpotFeeAsset::Received {
        true => Err(StockFeesInShares),
        false => Ok(()),
    }
}

/// Refuses a US stock margin account that trades an instrument not quoted in its cash.
pub(super) fn check_stocks_quoted_in_cash(
    config: &MockExecutionConfig,
    instruments: &FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>>,
) -> Result<(), NotQuotedInCash> {
    let Some(margin) = config
        .spot_margin
        .as_ref()
        .and_then(SpotMarginRegime::us_equity)
    else {
        return Ok(());
    };
    let cash = margin.valuation_asset();
    instruments
        .iter()
        .filter(|(_, instrument)| instrument.underlying.quote != *cash)
        .min_by_key(|(name, _)| *name)
        .map_or(Ok(()), |(name, instrument)| {
            Err(NotQuotedInCash {
                instrument: name.clone(),
                quote: instrument.underlying.quote.clone(),
                cash: cash.clone(),
            })
        })
}

/// Why a [`SimulatedVenue`](super::SimulatedVenue) cannot enforce an entry of
/// [`MockExecutionConfig::order_rules`]. The first entry by instrument name is reported.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum InvalidOrderRules {
    /// The entry names an instrument the venue does not trade: likely a typo, which would leave
    /// the instrument meant unchecked.
    #[error("order rules are given for {0}, which the venue does not trade")]
    UnknownInstrument(InstrumentNameExchange),

    /// One of the entry's rules has a minimum above its maximum, so no value passes it.
    #[error("the {rule} rule of {instrument} has a minimum {min} above its maximum {max}")]
    MinAboveMax {
        /// The instrument the rules are for.
        instrument: InstrumentNameExchange,
        /// Which rule.
        rule: OrderRulesField,
        /// Its minimum.
        min: Decimal,
        /// Its maximum, below `min`.
        max: Decimal,
    },

    /// The entry's [`reference_band`](OrderRules::reference_band) cannot be enforced: see
    /// [`ReferenceBand::problem`](crate::rules::ReferenceBand::problem).
    #[error("the reference band of {instrument} cannot be enforced: {reason}")]
    ReferenceBand {
        /// The instrument the rules are for.
        instrument: InstrumentNameExchange,
        /// What is wrong with it.
        reason: &'static str,
    },
}

/// Refuses the first entry of `order_rules`, by instrument name, that the venue trading
/// `instruments` cannot enforce.
pub(super) fn check_order_rules(
    order_rules: &BTreeMap<InstrumentNameExchange, OrderRules>,
    instruments: &FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>>,
) -> Result<(), InvalidOrderRules> {
    for (instrument, rules) in order_rules {
        if !instruments.contains_key(instrument) {
            return Err(InvalidOrderRules::UnknownInstrument(instrument.clone()));
        }
        for (rule, value) in rules.by_field() {
            if let (Some(min), Some(max)) = (value.min, value.max)
                && min > max
            {
                return Err(InvalidOrderRules::MinAboveMax {
                    instrument: instrument.clone(),
                    rule,
                    min,
                    max,
                });
            }
        }
        if let Some(reason) = rules.reference_band.problem() {
            return Err(InvalidOrderRules::ReferenceBand {
                instrument: instrument.clone(),
                reason,
            });
        }
    }
    Ok(())
}

/// The anchor of an expiry-day rule cannot place the rule for an option a
/// [`SimulatedVenue`](super::SimulatedVenue) lists, such as one anchored to the session calendar
/// for an option whose expiry falls on a date with no session.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
#[error("the {rule} cannot be placed for the option {instrument}: {source}")]
pub struct ExpiryRuleUnplaceable {
    /// The rule.
    pub rule: ExpiryRule,
    /// The option, the first by name the anchor cannot place.
    pub instrument: InstrumentNameExchange,
    /// Why.
    #[source]
    pub source: ExpiryAnchorError,
}

/// An expiry-day rule of a [`SimulatedVenue`](super::SimulatedVenue), placed for each option by
/// an [`ExpiryAnchor`](crate::expiry::ExpiryAnchor).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExpiryRule {
    /// [`MockExecutionConfig::expiry_sell_out`].
    SellOut,
    /// [`MockExecutionConfig::expiry_day_cutoff`].
    DayCutoff,
    /// [`MockExecutionConfig::lapse_deadline`].
    LapseDeadline,
}

impl fmt::Display for ExpiryRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SellOut => "expiry sell-out",
            Self::DayCutoff => "expiry-day cutoff",
            Self::LapseDeadline => "lapse deadline",
        })
    }
}

/// Two names in one [`SimulatedVenue`](super::SimulatedVenue)'s configuration that name one asset
/// but are spelled differently, such as `BTC` and `btc`.
///
/// Two names name one asset when [`SameAsset`] says so: asset names on one exchange do when they
/// differ only in ASCII case. A live venue spells each asset one way, and building an instrument
/// index refuses two such names, so the venue refuses them too, rather than keep a balance under
/// each spelling, or look a price or the fee asset up under one spelling and miss it under the
/// other.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
#[error(
    "the configuration spells one asset two ways: {first} in {first_source}, {second} in \
     {second_source}"
)]
pub struct AssetSpelledTwice {
    /// The spelling the check read first. It reads the instruments in order of name, then the
    /// account's balances, the fee asset, the spot margin configuration and the fee model
    /// overrides.
    pub first: AssetNameExchange,
    /// Where [`first`](Self::first) was read.
    pub first_source: AssetSource,
    /// The other spelling.
    pub second: AssetNameExchange,
    /// Where [`second`](Self::second) was read.
    pub second_source: AssetSource,
}

/// Where a [`SimulatedVenue`](super::SimulatedVenue)'s configuration names an asset, as
/// [`AssetSpelledTwice`] reports it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum AssetSource {
    /// The base, quote or settlement asset of the instrument the venue lists under this name.
    Instrument(InstrumentNameExchange),
    /// A balance of the account the venue starts with: `initial_state`'s, or a restored
    /// snapshot's, including the debt it reports.
    Balance,
    /// [`MockExecutionConfig::fee_asset`].
    FeeAsset,
    /// [`MockExecutionConfig::spot_margin`]: its valuation asset, or an asset it sets a borrow
    /// limit or a collateral ratio for.
    SpotMargin,
    /// An underlying in [`MockExecutionConfig::fee_model_overrides`].
    FeeModelOverride,
    /// An underlying in [`MockExecutionConfig::session_overrides`].
    SessionOverride,
}

impl fmt::Display for AssetSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Instrument(name) => write!(f, "instrument {name}"),
            Self::Balance => f.write_str("a balance"),
            Self::FeeAsset => f.write_str("the fee asset"),
            Self::SpotMargin => f.write_str("the spot margin configuration"),
            Self::FeeModelOverride => f.write_str("a fee model override"),
            Self::SessionOverride => f.write_str("a session override"),
        }
    }
}

/// Refuses the first name in `names` that names an asset an earlier name spelled differently.
pub(super) fn check_spellings<'a>(
    names: impl IntoIterator<Item = (&'a AssetNameExchange, AssetSource)>,
) -> Result<(), AssetSpelledTwice> {
    // One entry per asset, compared with `SameAsset` so the rule has one definition. A venue's
    // configuration names few assets, and this runs once, when the venue is built.
    let mut seen: Vec<(&AssetNameExchange, AssetSource)> = Vec::new();
    for (name, source) in names {
        match seen
            .iter()
            .find(|(spelling, _)| spelling.is_same_asset(name))
        {
            Some((spelling, _)) if *spelling == name => {}
            Some((spelling, first_source)) => {
                return Err(AssetSpelledTwice {
                    first: (*spelling).clone(),
                    first_source: first_source.clone(),
                    second: name.clone(),
                    second_source: source,
                });
            }
            None => seen.push((name, source)),
        }
    }
    Ok(())
}

/// Every asset name a venue built from `config`, `instruments` and an account holding `balances`
/// is given, with where it was read, in the order [`AssetSpelledTwice::first`] states.
pub(super) fn configured_asset_names<'a>(
    config: &'a MockExecutionConfig,
    instruments: &'a FnvHashMap<InstrumentNameExchange, Instrument<ExchangeId, AssetNameExchange>>,
    balances: impl Iterator<Item = &'a AssetNameExchange> + 'a,
) -> impl Iterator<Item = (&'a AssetNameExchange, AssetSource)> + 'a {
    let listed = instruments
        .iter()
        .sorted_unstable_by_key(|(name, _)| *name)
        .flat_map(|(name, instrument)| {
            [&instrument.underlying.base, &instrument.underlying.quote]
                .into_iter()
                .chain(instrument.kind.settlement_asset())
                .map(|asset| (asset, AssetSource::Instrument(name.clone())))
        });
    let fee_asset = config
        .fee_asset
        .as_ref()
        .map(|fee_asset| (fee_asset.asset(), AssetSource::FeeAsset));
    let spot_margin = config
        .spot_margin
        .iter()
        .flat_map(|margin| margin.assets())
        .map(|asset| (asset, AssetSource::SpotMargin));
    let fee_overrides = config
        .fee_model_overrides
        .by_underlying()
        .flat_map(|(_, underlying, _)| [&underlying.base, &underlying.quote])
        .map(|asset| (asset, AssetSource::FeeModelOverride));
    let session_overrides = config
        .session_overrides
        .by_underlying()
        .flat_map(|(_, underlying, _)| [&underlying.base, &underlying.quote])
        .map(|asset| (asset, AssetSource::SessionOverride));
    listed
        .chain(balances.map(|asset| (asset, AssetSource::Balance)))
        .chain(fee_asset)
        .chain(spot_margin)
        .chain(fee_overrides)
        .chain(session_overrides)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(spelling: &str) -> AssetNameExchange {
        AssetNameExchange::new(spelling)
    }

    #[test]
    fn one_spelling_in_many_places_passes() {
        let btc = name("BTC");
        let usdt = name("USDT");

        let checked = check_spellings([
            (&btc, AssetSource::Balance),
            (&usdt, AssetSource::Balance),
            (&btc, AssetSource::FeeAsset),
            (&usdt, AssetSource::SpotMargin),
        ]);

        assert_eq!(checked, Ok(()));
    }

    #[test]
    fn two_spellings_of_one_asset_are_refused_naming_both_in_order() {
        let upper = name("BNB");
        let usdt = name("USDT");
        let lower = name("bnb");

        let checked = check_spellings([
            (&upper, AssetSource::Balance),
            (&usdt, AssetSource::Balance),
            (&lower, AssetSource::FeeAsset),
        ]);

        assert_eq!(
            checked,
            Err(AssetSpelledTwice {
                first: upper,
                first_source: AssetSource::Balance,
                second: lower,
                second_source: AssetSource::FeeAsset,
            })
        );
    }

    #[test]
    fn different_assets_pass() {
        let btc = name("BTC");
        let wbtc = name("WBTC");

        assert_eq!(
            check_spellings([(&btc, AssetSource::Balance), (&wbtc, AssetSource::Balance)]),
            Ok(())
        );
    }

    #[test]
    fn the_message_names_both_spellings_and_where_each_was_read() {
        let error = AssetSpelledTwice {
            first: name("BTC"),
            first_source: AssetSource::Instrument(InstrumentNameExchange::new("BTCUSDT")),
            second: name("btc"),
            second_source: AssetSource::Balance,
        };

        assert_eq!(
            error.to_string(),
            "the configuration spells one asset two ways: BTC in instrument BTCUSDT, btc in a \
             balance"
        );
    }
}
