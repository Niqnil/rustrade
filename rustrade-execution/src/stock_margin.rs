//! What a US stock margin account must keep as equity against each position, and the simulated
//! venue's configuration of such an account, [`UsEquityMarginConfig`].
//!
//! A requirement is a share of a position's value, which may depend on the stock's price and on
//! which side the position is, and for a short may not fall below an amount per share.
//! [`StockMarginRequirement::finra_minimum`] gives the minimums FINRA Rule 4210(c) sets. A
//! broker's own ("house") requirements are usually higher, and change: build them from
//! [`MarginBand`]s.

use crate::margin::{MarginEffect, default_auto_repay_at_cancel};
use rust_decimal::Decimal;
use rustrade_instrument::{Side, asset::name::AssetNameExchange};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};
use thiserror::Error;

/// The requirement on a stock priced at [`from_price`](Self::from_price) or more, up to the next
/// band of its [`MarginSchedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub struct MarginBand {
    /// The lowest price the band applies at.
    #[serde(with = "rust_decimal::serde::str")]
    pub from_price: Decimal,
    /// The share of the position's value required: 0.25 for 25%. It may be above one.
    #[serde(with = "rust_decimal::serde::str")]
    pub rate: Decimal,
    /// The least required per share, whatever [`rate`](Self::rate) comes to. Zero for none.
    #[serde(with = "rust_decimal::serde::str")]
    pub per_share: Decimal,
}

impl MarginBand {
    /// `rate` of the position's value from `from_price` up, with no minimum per share.
    pub fn new(from_price: Decimal, rate: Decimal) -> Self {
        Self {
            from_price,
            rate,
            per_share: Decimal::ZERO,
        }
    }

    /// This band, requiring at least `per_share` for each share.
    #[must_use]
    pub fn with_per_share(mut self, per_share: Decimal) -> Self {
        self.per_share = per_share;
        self
    }
}

/// The requirement on one side of a stock at every price, as bands in order of price.
///
/// The first band starts at zero and each later one at a higher price, so exactly one applies at
/// any price. Deserialising refuses what [`new`](Self::new) refuses.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(try_from = "Vec<MarginBand>", into = "Vec<MarginBand>")]
pub struct MarginSchedule(Vec<MarginBand>);

/// Why a [`MarginSchedule`] was refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum MarginScheduleError {
    /// No band applies at a price of zero: there are none, or the first starts higher.
    #[error("the first margin band must start at a price of zero")]
    NoBandAtZero,
    /// A band does not start above the one before it.
    #[error("the margin band from {0} does not start above the band before it")]
    NotAscending(Decimal),
    /// A band whose rate or minimum per share is negative.
    #[error("the margin band from {0} has a negative rate or minimum per share")]
    Negative(Decimal),
}

impl MarginSchedule {
    /// A schedule of `bands`, given in order of price.
    ///
    /// # Errors
    /// [`MarginScheduleError`] if the first band does not start at zero, a band does not start
    /// above the one before it, or a rate or minimum per share is negative.
    pub fn new(bands: Vec<MarginBand>) -> Result<Self, MarginScheduleError> {
        if bands.first().is_none_or(|band| !band.from_price.is_zero()) {
            return Err(MarginScheduleError::NoBandAtZero);
        }
        if let Some(pair) = bands
            .windows(2)
            .find(|pair| pair[1].from_price <= pair[0].from_price)
        {
            return Err(MarginScheduleError::NotAscending(pair[1].from_price));
        }
        if let Some(band) = bands
            .iter()
            .find(|band| band.rate < Decimal::ZERO || band.per_share < Decimal::ZERO)
        {
            return Err(MarginScheduleError::Negative(band.from_price));
        }
        Ok(Self(bands))
    }

    /// The equity required for each share of a stock priced at `price`.
    ///
    /// A price below zero is required what a price of zero is.
    ///
    /// # Panics
    /// If the band's rate times `price` is more than a [`Decimal`] holds.
    pub fn per_share(&self, price: Decimal) -> Decimal {
        let price = price.max(Decimal::ZERO);
        // The first band starts at zero, so one always applies.
        self.0
            .iter()
            .rev()
            .find(|band| band.from_price <= price)
            .map_or(Decimal::ZERO, |band| {
                (band.rate * price).max(band.per_share)
            })
    }

    /// The bands, in order of price.
    pub fn bands(&self) -> &[MarginBand] {
        &self.0
    }
}

impl TryFrom<Vec<MarginBand>> for MarginSchedule {
    type Error = MarginScheduleError;

    fn try_from(bands: Vec<MarginBand>) -> Result<Self, Self::Error> {
        Self::new(bands)
    }
}

impl From<MarginSchedule> for Vec<MarginBand> {
    fn from(schedule: MarginSchedule) -> Self {
        schedule.0
    }
}

/// What a stock position must be backed by, long and short.
///
/// A short's requirement is equity beyond the proceeds of the sale, which the account holds as
/// cash against the shares it owes: Regulation T's 150% of a short sale is a rate of 0.5 here.
///
/// A broker's house requirement, by price band (these figures are made up):
/// ```
/// use rust_decimal_macros::dec;
/// use rustrade_execution::stock_margin::{MarginBand, MarginSchedule, StockMarginRequirement};
///
/// let house = StockMarginRequirement::new(
///     // All of a stock below $3, else 30%.
///     MarginSchedule::new(vec![
///         MarginBand::new(dec!(0), dec!(1)),
///         MarginBand::new(dec!(3), dec!(0.3)),
///     ])?,
///     // The greater of 40% and $5 a share.
///     MarginSchedule::new(vec![MarginBand::new(dec!(0), dec!(0.4)).with_per_share(dec!(5))])?,
/// );
/// assert_eq!(house.long.per_share(dec!(100)), dec!(30));
/// assert_eq!(house.short.per_share(dec!(10)), dec!(5));
/// # Ok::<(), rustrade_execution::stock_margin::MarginScheduleError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StockMarginRequirement {
    /// The requirement on shares held.
    pub long: MarginSchedule,
    /// The requirement on shares owed.
    pub short: MarginSchedule,
}

impl StockMarginRequirement {
    /// `long` of shares held, and `short` of shares owed.
    pub fn new(long: MarginSchedule, short: MarginSchedule) -> Self {
        Self { long, short }
    }

    /// The maintenance minimums of FINRA Rule 4210(c): 25% of a long; of a short, the greater of
    /// 30% and $5 a share at $5 or more, and the greater of 100% and $2.50 a share below that.
    pub fn finra_minimum() -> Self {
        let band = |from_price, rate, per_share| MarginBand {
            from_price,
            rate,
            per_share,
        };
        Self {
            long: MarginSchedule(vec![band(
                Decimal::ZERO,
                Decimal::new(25, 2),
                Decimal::ZERO,
            )]),
            short: MarginSchedule(vec![
                band(Decimal::ZERO, Decimal::ONE, Decimal::new(25, 1)),
                band(Decimal::from(5), Decimal::new(3, 1), Decimal::from(5)),
            ]),
        }
    }

    /// Regulation T's initial requirement, 12 CFR 220.12: 50% of a long, and of a short 50% beyond
    /// the proceeds of the sale.
    pub fn regulation_t() -> Self {
        let half = || {
            MarginSchedule(vec![MarginBand {
                from_price: Decimal::ZERO,
                rate: Decimal::new(5, 1),
                per_share: Decimal::ZERO,
            }])
        };
        Self {
            long: half(),
            short: half(),
        }
    }

    /// The equity a position of `shares` must be backed by at `price`, held for
    /// [`Side::Buy`] and owed for [`Side::Sell`]. `shares` is a size, never negative.
    ///
    /// # Panics
    /// If the requirement is more than a [`Decimal`] holds.
    pub fn required(&self, side: Side, shares: Decimal, price: Decimal) -> Decimal {
        let schedule = match side {
            Side::Buy => &self.long,
            Side::Sell => &self.short,
        };
        shares * schedule.per_share(price)
    }
}

/// What the simulated venue does when a US stock margin account falls short of what it must keep,
/// set by [`UsEquityMarginConfig::with_enforcement`]. See that type's `# When the account falls
/// short`.
///
/// A **cutoff** falls each trading day, the time given here before that day's session closes
/// (zero for the close itself), on the venue's own session calendar:
/// [`MockExecutionConfig::sessions`] or [`SimulatedVenue::with_session_calendar`], not an
/// instrument's override. So it moves with an early close, and there is none on a weekend or a
/// holiday the calendar lists. Keep that time shorter than the sessions: a longer one puts a cutoff
/// before its session opens, on a weekend for some. A venue with a cutoff and no such calendar
/// panics when its clock first moves.
///
/// Serialised externally tagged in snake case, such as
/// `{"call": {"due_after": 2, "cutoff_before_close": {"secs": 600, "nanos": 0}}}`.
///
/// [`MockExecutionConfig::sessions`]: crate::client::mock::MockExecutionConfig::sessions
/// [`SimulatedVenue::with_session_calendar`]:
///     crate::exchange::mock::SimulatedVenue::with_session_calendar
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum MarginEnforcement {
    /// Liquidate at once, without a margin call, as Interactive Brokers does.
    Liquidate {
        /// When the initial requirement is checked each day, or `None` to check maintenance alone.
        /// Set it far enough inside the session for the liquidation to trade before the close.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cutoff_before_close: Option<Duration>,
    },
    /// Send a margin call, and liquidate what is left of the shortfall once the call is due.
    Call {
        /// How many cutoffs after the one ending the day of the call it falls due: 2 for two
        /// business days, 0 for the end of the same day. The day of a call ends at the first
        /// cutoff at or after it, so one sent after a day's cutoff belongs to the next day.
        due_after: u8,
        /// When the initial requirement is checked each day, and calls fall due.
        cutoff_before_close: Duration,
    },
}

impl MarginEnforcement {
    /// How long before each session's close the daily cutoff falls, or `None` without one.
    pub fn cutoff_before_close(&self) -> Option<Duration> {
        match self {
            Self::Liquidate {
                cutoff_before_close,
            } => *cutoff_before_close,
            Self::Call {
                cutoff_before_close,
                ..
            } => Some(*cutoff_before_close),
        }
    }
}

/// A US stock margin account on the simulated venue: what it must keep as equity against its
/// positions, and so what an order may open.
///
/// Set it as `MockExecutionConfig::spot_margin`. The venue then lends as
/// [`SpotMarginConfig`](crate::margin::SpotMarginConfig) describes under `# What it lends, and
/// when`, and repays as it describes under `# What it repays`, but limits an order by the rules
/// here instead of by one leverage limit.
///
/// Every instrument the venue trades must be quoted in the [valuation
/// asset](Self::valuation_asset), which is the account's cash. The venue refuses
/// [`SpotFeeAsset::Received`](crate::fee::SpotFeeAsset::Received), which takes a buy's fee out of
/// the shares, as no US broker does. Every other asset the account holds or owes is taken for a
/// stock.
///
/// # What an order may open
/// An order that opens or increases a position is refused if it would leave the account's equity
/// below its maintenance requirement. This gives the leverage FINRA Rule 4210 allows during the
/// day: at a requirement of 25%, up to four times the equity in long stock. It applies whether or
/// not the order needs a loan, since cash from a short sale can pay for a purchase that the
/// account's equity cannot support.
/// - **Equity** is cash plus the value of the stock held, less the value of the stock owed, each
///   with its interest, at the mid of each stock's market, else its last price. A holding the
///   venue cannot value counts as no equity. While it cannot value a stock the account owes, or
///   the one an order would open, it refuses every order that opens a position.
/// - **The requirement** is the sum over stocks of what
///   [`maintenance_of`](Self::maintenance_of) requires of the position, long or short, net of
///   what is owed.
/// - **An order that would trade at once** counts as filled in full at the price the venue's fill
///   model gives, before slippage, so what it pays in spread and fee lowers the equity it is
///   checked against.
/// - **A resting order** counts as if filled, valued at its limit price. For each stock the
///   requirement is the greatest of: the position as it is, with its resting buys filled, and
///   with its resting sells filled. A resting order that would close a position therefore
///   releases nothing until it fills.
///
/// - **A held order** ([`MarketOrderTiming::NextBar`], a stale market, a halt or a closed session)
///   is checked when it arrives and again when it is released, at the price it then meets. One the
///   account can no longer support is cancelled with [`EndReason::InsufficientFunds`].
///
/// [`MarketOrderTiming::NextBar`]: crate::fill::MarketOrderTiming::NextBar
/// [`EndReason::InsufficientFunds`]: crate::order::state::EndReason::InsufficientFunds
///
/// An order that only reduces a position is never refused for margin. One that flips a position
/// needs margin for the part it opens. An order opens a position if the orders resting on its side
/// already close all there is.
///
/// Buying an option needs its premium in full: what an order buying one to open would pay, and what
/// resting option buys would, comes off the equity above. An amend is refused only if it leaves
/// the account short of its requirement and by more than it was.
///
/// Each refusal is an [`ApiError::BalanceInsufficient`] in the valuation asset, as a live stock
/// broker's "insufficient buying power" is.
///
/// [`ApiError::BalanceInsufficient`]: crate::error::ApiError::BalanceInsufficient
///
/// # Minimum equity
/// An order that opens a position is refused if it needs a loan, of cash or of stock, while the
/// account's equity is below [`minimum_equity`](Self::minimum_equity): $2,000 by default, as
/// FINRA Rule 4210(b) sets. Below it the account can still buy with the cash it has.
///
/// # When the account falls short
/// By default nothing happens to an account whose equity falls below its requirement, but that it
/// can open nothing more. With [`with_enforcement`](Self::with_enforcement) the venue checks two
/// requirements, on the positions held, resting orders apart:
/// - **Maintenance**, after each market tick and each move of its clock: the account falls short
///   while its equity is below what [`maintenance_of`](Self::maintenance_of) requires.
/// - **Initial**, at each day's cutoff: the account falls short if its equity is below what
///   [`initial`](Self::initial) requires (or maintenance, for a stock where that is more), and the
///   day's trades raised that requirement. The shortfall is the lesser of what the equity lacks and
///   what those trades added, measured from the positions at the cutoff before at the current
///   prices, so a fall in price alone never causes one. An account may therefore hold four times
///   its equity during the day, but only twice overnight.
///
/// While a stock the account holds or owes has no price yet, as after a restore, the venue checks
/// neither, and warns once; a cutoff passed meanwhile leaves its day's trades to the next one. An
/// asset held that no instrument of the venue prices counts for nothing. So does a stock sold since
/// the cutoff before and without a price now, in what the day's trades are measured from: the
/// initial shortfall can then be more than those trades added, a fall in price included, though
/// never more than what the equity lacks.
///
/// A shortfall is liquidated at the first input at or after it is due, if it is still there then.
/// A driver that does not stop at each
/// [`next_deadline`](crate::exchange::mock::SimulatedVenue::next_deadline) therefore gives the
/// account until its next input.
///
/// ## Margin calls
/// Under [`MarginEnforcement::Call`] each shortfall sends a
/// [`NoticeKind::MarginCall`](crate::notice::NoticeKind::MarginCall), and a
/// [`NoticeKind::MarginRestored`](crate::notice::NoticeKind::MarginRestored) once it is gone,
/// whether by trading or because prices moved. The notice's status is `maintenance` or `initial`,
/// and an account may have a call of each kind. Its margin level is the account's equity over that
/// requirement, `None` if nothing is required. A shortfall that comes back is a new call, due
/// later. A call due and not met is liquidated: the notice of that ends the call, and no
/// `MarginRestored` follows, even if prices end the shortfall before anything trades.
///
/// ## Liquidation
/// The venue sends a [`NoticeKind::Liquidation`](crate::notice::NoticeKind::Liquidation), with the
/// status and level as above, cancels every open order, then closes only as much as ends the
/// shortfall: the position whose closing frees the most of the requirement first, then the next.
/// Each trade is sized with its spread and fee counted and rounded up to the instrument's quantity
/// step, else to a whole share; a fee charged only from some order size can make it larger than it
/// need be, and one paid in a [`fee_asset`](crate::client::mock::MockExecutionConfig::fee_asset) is
/// not counted, so that a further trade may follow. A position that cannot end the shortfall is
/// closed whole, even where its spread and fee cost more than closing it frees. A trade fills as a
/// market order would on arrival, within the price band and the depth on offer, however old the
/// market is ([`StaleMarketPolicy`](crate::fill::StaleMarketPolicy) holds orders, not these), and
/// is reported as a [`SpotMarginLiquidation`](crate::margin::SpotMarginLiquidation)'s trades are.
/// There is no liquidation fee. Covering a short borrows the cash it lacks.
///
/// A stock that is halted, or whose session is closed under a
/// [`ClosedSessionPolicy`](crate::client::mock::ClosedSessionPolicy) other than `Off`, is not
/// traded. The liquidation then goes on to the next stock, and continues at each later input until
/// the shortfall is gone, cancelling what has been placed since, without another notice. Until
/// then the venue refuses every order that opens a position, and warns once.
///
/// # What it does not model
/// - **A call brought forward.** A broker may liquidate before a call is due when equity is far
///   below the requirement, or gone. Here the call runs its course.
/// - **Shares securing a short call** are not sold in a liquidation while they secure it.
/// - **What a resting order's fill costs beyond its limit.** Its fee is not counted while it rests,
///   nor what it loses against the mid, so the fill of one accepted at the limit of what the
///   account supports can leave the account below its requirement.
/// - **An order seeded through `initial_state`** counts against every other order, but is not
///   itself checked when it fills.
/// - **An exercised or assigned option** delivers its stock whatever the requirement, as the
///   clearing house does.
/// - **Options and CFDs held.** Their value and unrealised profit are in neither the equity nor the
///   requirement, and the cash securing a short option still counts as equity.
/// - **Concentration.** A broker may require more of an account holding mostly one stock. Give that
///   stock a requirement of its own with [`with_stock_maintenance`](Self::with_stock_maintenance).
///
/// Serialised, amounts are decimal strings. `minimum_equity`, `maintenance` and
/// `auto_repay_at_cancel` take their defaults when left out, as does `initial`; `enforcement` is
/// left out when off, and `stock_maintenance` is a map from stock to requirement, left out when
/// empty. Deserialising refuses what the builders refuse, and a
/// key it does not know, since a misspelled requirement would otherwise lend at the default one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(try_from = "UsEquityMarginRepr", into = "UsEquityMarginRepr")]
pub struct UsEquityMarginConfig(UsEquityMarginRepr);

/// The serialised form of a [`UsEquityMarginConfig`], before validation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct UsEquityMarginRepr {
    valuation_asset: AssetNameExchange,
    margin_effect: MarginEffect,
    #[serde(default = "default_auto_repay_at_cancel")]
    auto_repay_at_cancel: bool,
    #[serde(default = "default_minimum_equity", with = "rust_decimal::serde::str")]
    minimum_equity: Decimal,
    #[serde(default = "StockMarginRequirement::finra_minimum")]
    maintenance: StockMarginRequirement,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    stock_maintenance: BTreeMap<AssetNameExchange, StockMarginRequirement>,
    #[serde(default = "StockMarginRequirement::regulation_t")]
    initial: StockMarginRequirement,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enforcement: Option<MarginEnforcement>,
}

/// FINRA Rule 4210(b)'s minimum equity for a margin account, in dollars.
fn default_minimum_equity() -> Decimal {
    Decimal::from(2_000)
}

/// Why a [`UsEquityMarginConfig`] was refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum UsEquityMarginConfigError {
    /// A negative minimum equity.
    #[error("US equity margin minimum_equity {0} is negative")]
    NegativeMinimumEquity(Decimal),
    /// A maintenance requirement with a rate of zero, which would lend without limit.
    #[error(
        "US equity margin maintenance{} has a rate of zero from a price of {from_price}, which \
         would lend without limit",
        .stock.as_ref().map(|stock| format!(" of {stock}")).unwrap_or_default()
    )]
    #[non_exhaustive]
    ZeroRate {
        /// The stock whose requirement it is, or `None` for the one every other stock has.
        stock: Option<AssetNameExchange>,
        /// Where the band with the rate starts.
        from_price: Decimal,
    },
}

impl UsEquityMarginConfig {
    /// A US stock margin account whose cash is `valuation_asset`, applying `margin_effect` to each
    /// order that does not carry its own, with FINRA's minimums:
    /// [`StockMarginRequirement::finra_minimum`] of every stock, and $2,000 of equity to borrow.
    ///
    /// The effect has no default, so that a configuration says whether the venue may take on debt
    /// for an order. Brokers usually lend without being asked, which is
    /// [`MarginEffect::Borrow`].
    pub fn new(valuation_asset: AssetNameExchange, margin_effect: MarginEffect) -> Self {
        Self(UsEquityMarginRepr {
            valuation_asset,
            margin_effect,
            auto_repay_at_cancel: default_auto_repay_at_cancel(),
            minimum_equity: default_minimum_equity(),
            maintenance: StockMarginRequirement::finra_minimum(),
            stock_maintenance: BTreeMap::new(),
            initial: StockMarginRequirement::regulation_t(),
            enforcement: None,
        })
    }

    /// This configuration, repaying a loan its order no longer needs when `auto_repay_at_cancel`
    /// is true, the default, and leaving it owed when false. See
    /// [`SpotMarginConfig::with_auto_repay_at_cancel`].
    ///
    /// [`SpotMarginConfig::with_auto_repay_at_cancel`]:
    ///     crate::margin::SpotMarginConfig::with_auto_repay_at_cancel
    #[must_use]
    pub fn with_auto_repay_at_cancel(mut self, auto_repay_at_cancel: bool) -> Self {
        self.0.auto_repay_at_cancel = auto_repay_at_cancel;
        self
    }

    /// This configuration, lending nothing to open a position while the account's equity is below
    /// `minimum_equity`. Zero for no minimum.
    ///
    /// # Errors
    /// [`UsEquityMarginConfigError::NegativeMinimumEquity`] if `minimum_equity` is negative.
    pub fn with_minimum_equity(
        mut self,
        minimum_equity: Decimal,
    ) -> Result<Self, UsEquityMarginConfigError> {
        self.0.minimum_equity = minimum_equity;
        Self::try_from(self.0)
    }

    /// This configuration, requiring `maintenance` of every stock without a requirement of its own,
    /// in place of FINRA's minimum: a broker's house requirement.
    ///
    /// # Errors
    /// [`UsEquityMarginConfigError::ZeroRate`] if any band's rate is zero.
    pub fn with_maintenance(
        mut self,
        maintenance: StockMarginRequirement,
    ) -> Result<Self, UsEquityMarginConfigError> {
        self.0.maintenance = maintenance;
        Self::try_from(self.0)
    }

    /// This configuration, requiring `maintenance` of `stock`, whatever every other stock has.
    /// Replaces any requirement `stock` had of its own.
    ///
    /// # Errors
    /// [`UsEquityMarginConfigError::ZeroRate`] if any band's rate is zero.
    pub fn with_stock_maintenance(
        mut self,
        stock: AssetNameExchange,
        maintenance: StockMarginRequirement,
    ) -> Result<Self, UsEquityMarginConfigError> {
        self.0.stock_maintenance.insert(stock, maintenance);
        Self::try_from(self.0)
    }

    /// This configuration, requiring `initial` of what the day's trades opened at each daily
    /// cutoff, in place of [`StockMarginRequirement::regulation_t`]. Read only with an
    /// [enforcement](Self::with_enforcement) that has a cutoff.
    ///
    /// A stock whose maintenance requirement is more is required that instead, so a rate of zero
    /// leaves maintenance alone.
    #[must_use]
    pub fn with_initial(mut self, initial: StockMarginRequirement) -> Self {
        self.0.initial = initial;
        self
    }

    /// This configuration, acting as `enforcement` says when the account falls short of what it
    /// must keep. See `# When the account falls short`. Off by default.
    #[must_use]
    pub fn with_enforcement(mut self, enforcement: MarginEnforcement) -> Self {
        self.0.enforcement = Some(enforcement);
        self
    }

    /// The account's cash, which equity and requirements are valued in.
    pub fn valuation_asset(&self) -> &AssetNameExchange {
        &self.0.valuation_asset
    }

    /// The effect of an order whose request carries none.
    pub fn margin_effect(&self) -> MarginEffect {
        self.0.margin_effect
    }

    /// Whether a loan its order no longer needs is repaid. See
    /// [`with_auto_repay_at_cancel`](Self::with_auto_repay_at_cancel).
    pub fn auto_repay_at_cancel(&self) -> bool {
        self.0.auto_repay_at_cancel
    }

    /// The least equity the account may have and still borrow to open a position. See
    /// [`with_minimum_equity`](Self::with_minimum_equity).
    pub fn minimum_equity(&self) -> Decimal {
        self.0.minimum_equity
    }

    /// The maintenance requirement of `stock`: its own, else the one every other stock has.
    pub fn maintenance_of(&self, stock: &AssetNameExchange) -> &StockMarginRequirement {
        self.0
            .stock_maintenance
            .get(stock)
            .unwrap_or(&self.0.maintenance)
    }

    /// The initial requirement, checked at each daily cutoff. See
    /// [`with_initial`](Self::with_initial).
    pub fn initial(&self) -> &StockMarginRequirement {
        &self.0.initial
    }

    /// What the venue does when the account falls short, or `None` if nothing. See
    /// [`with_enforcement`](Self::with_enforcement).
    pub fn enforcement(&self) -> Option<MarginEnforcement> {
        self.0.enforcement
    }

    /// Every asset this configuration names.
    pub(crate) fn assets(&self) -> impl Iterator<Item = &AssetNameExchange> {
        std::iter::once(&self.0.valuation_asset).chain(self.0.stock_maintenance.keys())
    }
}

impl TryFrom<UsEquityMarginRepr> for UsEquityMarginConfig {
    type Error = UsEquityMarginConfigError;

    fn try_from(repr: UsEquityMarginRepr) -> Result<Self, Self::Error> {
        if repr.minimum_equity < Decimal::ZERO {
            return Err(UsEquityMarginConfigError::NegativeMinimumEquity(
                repr.minimum_equity,
            ));
        }
        let requirements = std::iter::once((None, &repr.maintenance)).chain(
            repr.stock_maintenance
                .iter()
                .map(|(stock, requirement)| (Some(stock), requirement)),
        );
        for (stock, StockMarginRequirement { long, short }) in requirements {
            let mut bands = long.bands().iter().chain(short.bands());
            if let Some(band) = bands.find(|band| band.rate.is_zero()) {
                return Err(UsEquityMarginConfigError::ZeroRate {
                    stock: stock.cloned(),
                    from_price: band.from_price,
                });
            }
        }
        Ok(Self(repr))
    }
}

impl From<UsEquityMarginConfig> for UsEquityMarginRepr {
    fn from(config: UsEquityMarginConfig) -> Self {
        config.0
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn finra_requires_a_share_of_value_or_an_amount_per_share() {
        let finra = StockMarginRequirement::finra_minimum();
        for (side, price, required) in [
            (Side::Buy, dec!(100), dec!(250)),
            (Side::Buy, dec!(2), dec!(5)),
            (Side::Sell, dec!(100), dec!(300)),
            // 30% of 10 is 3, below the 5 a share.
            (Side::Sell, dec!(10), dec!(50)),
            (Side::Sell, dec!(5), dec!(50)),
            (Side::Sell, dec!(4.99), dec!(49.90)),
            (Side::Sell, dec!(1), dec!(25)),
        ] {
            assert_eq!(
                finra.required(side, dec!(10), price),
                required,
                "{side} at {price}"
            );
        }
        for schedule in [finra.long, finra.short] {
            assert_eq!(
                MarginSchedule::new(schedule.bands().to_vec()),
                Ok(schedule),
                "the preset is one `new` accepts"
            );
        }
    }

    #[test]
    fn a_band_applies_from_its_own_price() {
        let schedule = MarginSchedule::new(vec![
            MarginBand::new(dec!(0), dec!(1)),
            MarginBand::new(dec!(2.5), dec!(0.5)).with_per_share(dec!(1.3)),
            MarginBand::new(dec!(6), dec!(0.3)),
        ])
        .unwrap();
        for (price, required) in [
            (dec!(-1), dec!(0)),
            (dec!(2.4), dec!(2.4)),
            (dec!(2.5), dec!(1.3)),
            (dec!(4), dec!(2)),
            (dec!(6), dec!(1.8)),
        ] {
            assert_eq!(schedule.per_share(price), required, "{price}");
        }
    }

    #[test]
    fn a_schedule_must_cover_every_price_once() {
        use MarginScheduleError::{Negative, NoBandAtZero, NotAscending};
        let band = |from_price| MarginBand::new(from_price, dec!(0.5));
        for (bands, error) in [
            (vec![], NoBandAtZero),
            (vec![band(dec!(1))], NoBandAtZero),
            (
                vec![band(dec!(0)), band(dec!(5)), band(dec!(5))],
                NotAscending(dec!(5)),
            ),
            (
                vec![MarginBand::new(dec!(0), dec!(-0.1))],
                Negative(dec!(0)),
            ),
            (
                vec![band(dec!(0)), band(dec!(3)).with_per_share(dec!(-1))],
                Negative(dec!(3)),
            ),
        ] {
            let json = serde_json::to_string(&bands).unwrap();
            assert!(serde_json::from_str::<MarginSchedule>(&json).is_err());
            assert_eq!(MarginSchedule::new(bands), Err(error));
        }
    }

    #[test]
    fn a_requirement_round_trips_through_serde() {
        let finra = StockMarginRequirement::finra_minimum();
        let json = serde_json::to_string(&finra).unwrap();
        assert!(json.contains(r#""rate":"0.25""#), "{json}");
        assert_eq!(
            serde_json::from_str::<StockMarginRequirement>(&json).unwrap(),
            finra
        );
    }

    fn asset(name: &str) -> AssetNameExchange {
        AssetNameExchange::new(name)
    }

    fn flat(long: Decimal, short: Decimal) -> StockMarginRequirement {
        let schedule = |rate| MarginSchedule::new(vec![MarginBand::new(dec!(0), rate)]).unwrap();
        StockMarginRequirement {
            long: schedule(long),
            short: schedule(short),
        }
    }

    #[test]
    fn a_configuration_defaults_to_finra_s_minimums() {
        let config = UsEquityMarginConfig::new(asset("usd"), MarginEffect::Borrow);
        assert_eq!(config.minimum_equity(), dec!(2000));
        assert_eq!(
            config.maintenance_of(&asset("aapl")),
            &StockMarginRequirement::finra_minimum()
        );
        assert!(config.auto_repay_at_cancel());
        assert_eq!(
            serde_json::from_str::<UsEquityMarginConfig>(
                r#"{"valuation_asset":"usd","margin_effect":"borrow"}"#
            )
            .unwrap(),
            config,
            "what is left out takes its default"
        );
    }

    #[test]
    fn regulation_t_is_half_of_either_side() {
        let regulation_t = StockMarginRequirement::regulation_t();
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(regulation_t.required(side, dec!(3), dec!(100)), dec!(150));
        }
    }

    #[test]
    fn an_enforcement_is_off_by_default_and_round_trips() {
        let config = UsEquityMarginConfig::new(asset("usd"), MarginEffect::Borrow);
        assert_eq!(config.enforcement(), None);
        assert_eq!(config.initial(), &StockMarginRequirement::regulation_t());
        assert!(
            !serde_json::to_string(&config)
                .unwrap()
                .contains("enforcement")
        );

        let ten_minutes = Duration::from_secs(600);
        for (enforcement, cutoff, json) in [
            (
                MarginEnforcement::Liquidate {
                    cutoff_before_close: None,
                },
                None,
                r#"{"liquidate":{}}"#,
            ),
            (
                MarginEnforcement::Liquidate {
                    cutoff_before_close: Some(ten_minutes),
                },
                Some(ten_minutes),
                r#"{"liquidate":{"cutoff_before_close":{"secs":600,"nanos":0}}}"#,
            ),
            (
                MarginEnforcement::Call {
                    due_after: 2,
                    cutoff_before_close: ten_minutes,
                },
                Some(ten_minutes),
                r#"{"call":{"due_after":2,"cutoff_before_close":{"secs":600,"nanos":0}}}"#,
            ),
        ] {
            assert_eq!(enforcement.cutoff_before_close(), cutoff);
            assert_eq!(serde_json::to_string(&enforcement).unwrap(), json);
            let config = config
                .clone()
                .with_enforcement(enforcement)
                .with_initial(flat(dec!(0.6), dec!(0.7)));
            let json = serde_json::to_string(&config).unwrap();
            let read = serde_json::from_str::<UsEquityMarginConfig>(&json).unwrap();
            assert_eq!(read, config);
            assert_eq!(read.enforcement(), Some(enforcement));
            assert_eq!(read.initial(), &flat(dec!(0.6), dec!(0.7)));
        }
    }

    #[test]
    fn a_misspelled_key_is_refused() {
        let error = serde_json::from_str::<UsEquityMarginConfig>(
            r#"{"valuation_asset":"usd","margin_effect":"borrow","stock_maintenence":{}}"#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("stock_maintenence"), "{error}");
    }

    #[test]
    fn a_stock_s_own_requirement_replaces_the_account_s() {
        let config = UsEquityMarginConfig::new(asset("usd"), MarginEffect::NoSideEffect)
            .with_maintenance(flat(dec!(0.3), dec!(0.4)))
            .unwrap()
            .with_stock_maintenance(asset("gme"), flat(dec!(1), dec!(3)))
            .unwrap()
            .with_minimum_equity(dec!(0))
            .unwrap()
            .with_auto_repay_at_cancel(false);
        assert_eq!(
            config.maintenance_of(&asset("aapl")),
            &flat(dec!(0.3), dec!(0.4))
        );
        assert_eq!(
            config.maintenance_of(&asset("gme")),
            &flat(dec!(1), dec!(3))
        );
        assert_eq!(config.margin_effect(), MarginEffect::NoSideEffect);
        assert!(!config.auto_repay_at_cancel());
        assert_eq!(
            config.assets().collect::<Vec<_>>(),
            [&asset("usd"), &asset("gme")]
        );
        let json = serde_json::to_string(&config).unwrap();
        assert_eq!(
            serde_json::from_str::<UsEquityMarginConfig>(&json).unwrap(),
            config
        );
    }

    #[test]
    fn a_configuration_that_lends_without_limit_is_refused() {
        use UsEquityMarginConfigError::{NegativeMinimumEquity, ZeroRate};
        let config = UsEquityMarginConfig::new(asset("usd"), MarginEffect::Borrow);
        assert_eq!(
            config.clone().with_minimum_equity(dec!(-1)),
            Err(NegativeMinimumEquity(dec!(-1)))
        );
        for requirement in [flat(dec!(0), dec!(1)), flat(dec!(1), dec!(0))] {
            assert_eq!(
                config.clone().with_maintenance(requirement.clone()),
                Err(ZeroRate {
                    stock: None,
                    from_price: dec!(0)
                })
            );
            let error = config
                .clone()
                .with_stock_maintenance(asset("gme"), requirement)
                .unwrap_err();
            assert!(error.to_string().contains("maintenance of gme"), "{error}");
        }
        assert!(
            serde_json::from_str::<UsEquityMarginConfig>(
                r#"{"valuation_asset":"usd","margin_effect":"borrow","minimum_equity":"-1"}"#
            )
            .is_err()
        );
    }
}
