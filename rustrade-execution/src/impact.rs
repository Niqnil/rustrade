//! What a simulated taker pays for its size, where the market data shows no size on offer.
//!
//! [`MarketImpactConfig`] has a simulated venue charge a taker for its share of what recently
//! traded, and limit that share. Set it with
//! [`MockExecutionConfig::market_impact`](crate::client::mock::MockExecutionConfig::market_impact).
//!
//! # Backtest-only
//!
//! Only simulated execution models impact. Live execution clients receive real fill prices from
//! the venue.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

/// The cost of a taker's size on a simulated venue, and the most of recent volume it may take.
///
/// Candles and trades say what traded, not what was on offer. Without this configuration a
/// simulated venue fills a taker on such data whole and at one price, whatever its size: an order
/// for a thousand times what a bar traded gets the price of an order for one unit.
///
/// # The cost
/// The venue measures two things over one trailing window of each instrument's own data: the
/// volume `V` that traded, and the volatility `σ` of the price, the square root of the sum of the
/// squared returns. A taker that brings the account's share of `V` to `s` has moved the price by
///
/// `impact(s) = coefficient × σ × s ^ exponent`
///
/// and pays the average of that over the part of the curve it covers, since its first units trade
/// before its last ones have moved the price. At the default exponent of one half, an order with
/// none before it pays two thirds of `impact(s)`. The cost is a fraction `c` of the price: a buy
/// fills at `price × (1 + c)`, and a sell at `price / (1 + c)`, which stays above zero however
/// large `c` is.
///
/// For example, where 1,000,000 traded in the window and its volatility was 2%, a market order
/// for 10,000 pays 0.067% at the defaults, and one for 100 pays 0.0067%.
///
/// `σ` and `V` are of the same window. A longer window raises the volatility by about the square
/// root of its length, and the volume in proportion to it, so the two nearly cancel at the default
/// exponent, and the window's length matters little to the cost.
///
/// **Splitting an order does not make it cheaper.** What the account took on the same side while
/// the window's data was recorded counts as already traded, so each part starts where the last one
/// left the curve, and the parts of a buy together pay what the whole would. The parts of a sell
/// get a little more than the whole, by about the square of the cost, as each divides by its own. A
/// take leaves the count as the data it followed leaves the window.
///
/// # The most it may take
/// At most `max_share` of `V` is there for the account's takers on one side between them, those
/// still counted from the window included. The square root describes small shares, up to about a
/// tenth of the volume. Beyond that, a real order of its size costs more than it says.
///
/// What a taker cannot fill is treated as where a book shows too little: a market or an immediate
/// order's ends as the venue's [`ImmediateRemainder`](crate::fill::ImmediateRemainder) says, a
/// fill-or-kill order trades nothing, and a limit order's remainder rests at its limit. Resting, it
/// is a maker's, and fills whole when the market next reaches it, unless
/// [`RestingLiquidity::Capped`](crate::fill::RestingLiquidity::Capped) caps it: set the two
/// together. The most an order may take is rounded down to the instrument's quantity step where its
/// [`OrderRules`](crate::rules::OrderRules) give one.
///
/// # The window
/// The window is [`window`](Self::window) of **trading time**,
/// [`DEFAULT_WINDOW`](Self::DEFAULT_WINDOW) unless set: the time the bars it was given cover.
/// Nights, weekends and minutes with no bars cover none of it. The price's move across them counts
/// towards the volatility as any other does: on an instrument that seldom trades, those are the
/// only moves there are. So a large move overnight raises the cost until it leaves the window. A
/// day of trading time is a day of a market that never closes, and about 3.7 regular sessions of US
/// stocks. A strategy trading bars of a few seconds may want an hour. The window always reaches
/// back to at least two steps (see below), so daily bars fill one of a day with two bars. Where the
/// venue has a [session calendar](crate::client::mock::MockExecutionConfig::sessions), a daily bar
/// covers only its session, and regular sessions of US stocks fill it with four.
///
/// **An order that would take is rejected until the window is full,** with the reason, and so is
/// one where a full window holds no volume. A limit order that only rests is not. To trade from the
/// first instant of a run, give the venue what traded before it, with
/// [`with_market_history`](crate::exchange::mock::SimulatedVenue::with_market_history), or begin
/// its data a window earlier. An order already held for a later market, as under
/// [`StaleMarketPolicy::Wait`](crate::fill::StaleMarketPolicy::Wait), is rejected when it is
/// released.
///
/// - **It needs a market feed.** A venue made by
///   [`SimulatedVenue::new`](crate::exchange::mock::SimulatedVenue::new) has none, so it rejects
///   every order.
/// - **Only what was complete before an order trades is counted.** An order held for the next bar
///   is priced on the window as it stood when the last bar before that one was counted, whatever
///   trades came between the two.
/// - **The window moves in steps** of a 240th of its length, six minutes of a day. Shorter bars are
///   joined until they cover one; a longer bar is one step. A step is counted once it is
///   complete, and one of trades once the next trade or bar after it shows that it is.
/// - **A feed of trades with no bars** covers each step in which something traded. One in which
///   nothing did covers nothing.
/// - **Bars of several timeframes, or beside trades, count once.** A bar that began before the data
///   already counted ended is left out, unless it is of the same timeframe as the last one. Bars of
///   one timeframe are told apart only by when they end, so two feeds of one must stamp them alike,
///   or their volume counts twice.
/// - **A bar must state its period and its volume, and a trade its size.** One that does not is
///   left out, and a window that never fills for it says so in each rejection. A second bar for one
///   period, such as a correction, is left out too.
/// - **Data from outside the instrument's session** is left out where its
///   [`ClosedSessionPolicy`](crate::client::mock::ClosedSessionPolicy) stops it from matching.
/// - **A price at or below zero** has no return, so the move to or from it counts as none.
/// - **Fewer than 20 steps in a full window** make a noisy volatility. The venue warns once for the
///   instrument.
///
/// Volume is taken to be in the unit orders are sized in: see
/// [`MarketBar::volume`](crate::market::MarketBar::volume).
///
/// # What it applies to
/// Every fill that takes liquidity and has no size on offer to take it from. Where the feed gives a
/// size for the side an order takes from, that size caps the order, as it does without this
/// configuration, and the order pays no impact and needs no full window.
///
/// - **The spread and [`SlippageConfig`](crate::slippage::SlippageConfig) are separate costs.** The
///   impact is added to the price the fill model and the slippage give.
/// - **A limit order's limit, and a price band, still bound the price** after the impact. So a
///   limit order at the last price pays no impact on what it takes, up to `max_share`.
/// - **A resting order** fills as a maker, at its limit, and pays none.
/// - **Checks made before an order trades** (the cash held for an order waiting for a bar, a margin
///   account's requirement, an order's notional) use the price before impact, as they use the price
///   before slippage. The fill is paid for at its own price, so an order the account can afford
///   only without the impact is refused, or cancelled if it was held.
/// - **The venue's own closing trades** (a liquidation, a margin call, the sale of an option before
///   expiry) pay the impact of their size, but are not held to `max_share`: a venue that must close
///   a position does so at what it costs. A liquidation is sized before the impact is known, so a
///   sale may be larger than the size it pays for, by about as much as the impact moves its price,
///   and a purchase may leave some of what it could spend for the next pass. Where the window is
///   not full they pay none, and the venue warns.
///
/// # What it does not model
/// - **The other side's liquidity at the moment of the order.** The cost is an average over how
///   markets have absorbed orders of such a share, not the book the order would have met.
/// - **The market does not remember.** The account's trades move no price in the data, and no other
///   order pays for them.
/// - **The impact does not fade within the window.** In a real market it fades over hours to days.
///
/// A venue's snapshot holds the windows, so a restored venue need not fill them again. A split
/// restates them.
///
/// # Validation
/// The constructors refuse what cannot be applied, and so does deserialising. Serialised as an
/// object of `max_share`, `window`, `coefficient` and `exponent`, of which only `max_share` is
/// required to read one.
///
/// # Example
/// ```
/// use rust_decimal::Decimal;
/// use rustrade_execution::impact::MarketImpactConfig;
/// use std::time::Duration;
///
/// # fn main() -> Result<(), rustrade_execution::impact::MarketImpactConfigError> {
/// // At most a tenth of what traded in the last hour of trading time.
/// let impact = MarketImpactConfig::new(Decimal::new(1, 1))?
///     .with_window(Duration::from_secs(60 * 60))?;
/// assert_eq!(impact.coefficient(), Decimal::new(5, 1));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(try_from = "MarketImpactRepr", into = "MarketImpactRepr")]
pub struct MarketImpactConfig(MarketImpactRepr);

/// The serialised form of a [`MarketImpactConfig`], before validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct MarketImpactRepr {
    #[serde(with = "rust_decimal::serde::str")]
    max_share: Decimal,
    #[serde(default = "default_window")]
    window: Duration,
    #[serde(default = "default_coefficient", with = "rust_decimal::serde::str")]
    coefficient: Decimal,
    #[serde(default = "default_exponent", with = "rust_decimal::serde::str")]
    exponent: Decimal,
}

fn default_window() -> Duration {
    MarketImpactConfig::DEFAULT_WINDOW
}

fn default_coefficient() -> Decimal {
    MarketImpactConfig::DEFAULT_COEFFICIENT
}

fn default_exponent() -> Decimal {
    MarketImpactConfig::DEFAULT_EXPONENT
}

impl MarketImpactConfig {
    /// A day of trading time.
    pub const DEFAULT_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

    /// One half, about what studies of large orders in stocks, futures and other markets find.
    pub const DEFAULT_COEFFICIENT: Decimal = Decimal::from_parts(5, 0, 0, false, 1);

    /// One half: the impact grows with the square root of the share.
    pub const DEFAULT_EXPONENT: Decimal = Decimal::from_parts(5, 0, 0, false, 1);

    /// The highest exponent accepted.
    pub const MAX_EXPONENT: Decimal = Decimal::TWO;

    /// Impact at the default window, coefficient and exponent, where the account's takers on one
    /// side may take at most `max_share` of the window's volume: `0.1` for a tenth.
    ///
    /// # Errors
    /// Returns [`MarketImpactConfigError::MaxShare`] unless `0 < max_share ≤ 1`.
    pub fn new(max_share: Decimal) -> Result<Self, MarketImpactConfigError> {
        Self::try_from(MarketImpactRepr {
            max_share,
            window: Self::DEFAULT_WINDOW,
            coefficient: Self::DEFAULT_COEFFICIENT,
            exponent: Self::DEFAULT_EXPONENT,
        })
    }

    /// This configuration, measuring volume and volatility over `window` of trading time.
    ///
    /// # Errors
    /// Returns [`MarketImpactConfigError::EmptyWindow`] for a window of zero, over which nothing
    /// trades, so every order would be rejected.
    pub fn with_window(self, window: Duration) -> Result<Self, MarketImpactConfigError> {
        Self::try_from(MarketImpactRepr { window, ..self.0 })
    }

    /// This configuration, with the impact scaled by `coefficient`. Zero charges nothing, and
    /// leaves only the limit on what an order may take.
    ///
    /// # Errors
    /// Returns [`MarketImpactConfigError::NegativeCoefficient`] for one below zero.
    pub fn with_coefficient(self, coefficient: Decimal) -> Result<Self, MarketImpactConfigError> {
        Self::try_from(MarketImpactRepr {
            coefficient,
            ..self.0
        })
    }

    /// This configuration, with the impact growing as the share to the power of `exponent`.
    /// Studies find between 0.4 and 0.7. One is an impact in proportion to the share.
    ///
    /// # Errors
    /// Returns [`MarketImpactConfigError::Exponent`] unless `0 < exponent ≤ 2`.
    pub fn with_exponent(self, exponent: Decimal) -> Result<Self, MarketImpactConfigError> {
        Self::try_from(MarketImpactRepr { exponent, ..self.0 })
    }

    /// The most of the window's volume the account's takers on one side may take, as a fraction.
    pub fn max_share(&self) -> Decimal {
        self.0.max_share
    }

    /// How much trading time volume and volatility are measured over.
    pub fn window(&self) -> Duration {
        self.0.window
    }

    /// What the impact is scaled by.
    pub fn coefficient(&self) -> Decimal {
        self.0.coefficient
    }

    /// The power of the share the impact grows with.
    pub fn exponent(&self) -> Decimal {
        self.0.exponent
    }
}

impl TryFrom<MarketImpactRepr> for MarketImpactConfig {
    type Error = MarketImpactConfigError;

    fn try_from(repr: MarketImpactRepr) -> Result<Self, Self::Error> {
        let MarketImpactRepr {
            max_share,
            window,
            coefficient,
            exponent,
        } = repr;
        if max_share <= Decimal::ZERO || max_share > Decimal::ONE {
            return Err(MarketImpactConfigError::MaxShare(max_share));
        }
        if window.is_zero() {
            return Err(MarketImpactConfigError::EmptyWindow);
        }
        if coefficient < Decimal::ZERO {
            return Err(MarketImpactConfigError::NegativeCoefficient(coefficient));
        }
        if exponent <= Decimal::ZERO || exponent > Self::MAX_EXPONENT {
            return Err(MarketImpactConfigError::Exponent(exponent));
        }
        Ok(Self(repr))
    }
}

impl From<MarketImpactConfig> for MarketImpactRepr {
    fn from(config: MarketImpactConfig) -> Self {
        config.0
    }
}

/// Why a [`MarketImpactConfig`] was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum MarketImpactConfigError {
    /// A largest share of zero or below, which would fill nothing, or above one, which would fill
    /// more than traded.
    #[error("largest share of volume {0} is not above 0 and at most 1")]
    MaxShare(Decimal),
    /// A window of zero, which nothing trades in, so every order would be rejected.
    #[error("the window volume is measured over is zero, so it would never hold any")]
    EmptyWindow,
    /// A coefficient below zero, which would pay an order for its size.
    #[error("impact coefficient {0} is negative; impact is a cost, so it is at least 0")]
    NegativeCoefficient(Decimal),
    /// An exponent of zero or below, under which a larger order would cost no more a unit, or
    /// above two.
    #[error("impact exponent {0} is not above 0 and at most 2")]
    Exponent(Decimal),
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    fn tenth() -> MarketImpactConfig {
        MarketImpactConfig::new(d("0.1")).unwrap()
    }

    #[test]
    fn the_defaults_are_a_day_and_two_halves() {
        let config = tenth();
        assert_eq!(config.max_share(), d("0.1"));
        assert_eq!(config.window(), Duration::from_secs(86_400));
        assert_eq!(config.coefficient(), d("0.5"));
        assert_eq!(config.exponent(), d("0.5"));
    }

    #[test]
    fn each_setting_changes_only_itself() {
        let hour = Duration::from_secs(3_600);
        let config = tenth()
            .with_window(hour)
            .and_then(|config| config.with_coefficient(d("0.8")))
            .and_then(|config| config.with_exponent(d("0.6")))
            .unwrap();
        assert_eq!(config.max_share(), d("0.1"));
        assert_eq!(config.window(), hour);
        assert_eq!(config.coefficient(), d("0.8"));
        assert_eq!(config.exponent(), d("0.6"));
    }

    #[test]
    fn settings_at_the_edge_are_accepted_and_past_it_refused() {
        use MarketImpactConfigError as Refused;

        assert!(MarketImpactConfig::new(Decimal::ONE).is_ok());
        for share in ["0", "-0.1", "1.01"] {
            let refused = MarketImpactConfig::new(d(share));
            assert_eq!(refused, Err(Refused::MaxShare(d(share))));
        }

        assert!(tenth().with_window(Duration::from_nanos(1)).is_ok());
        assert_eq!(
            tenth().with_window(Duration::ZERO),
            Err(Refused::EmptyWindow)
        );

        assert!(tenth().with_coefficient(Decimal::ZERO).is_ok());
        assert_eq!(
            tenth().with_coefficient(d("-0.1")),
            Err(Refused::NegativeCoefficient(d("-0.1")))
        );

        assert!(tenth().with_exponent(d("2")).is_ok());
        for exponent in ["0", "-0.5", "2.1"] {
            let refused = tenth().with_exponent(d(exponent));
            assert_eq!(refused, Err(Refused::Exponent(d(exponent))));
        }
    }

    #[test]
    fn it_round_trips_and_reads_with_only_the_share() {
        let json = serde_json::to_string(&tenth()).unwrap();
        assert_eq!(
            json,
            r#"{"max_share":"0.1","window":{"secs":86400,"nanos":0},"coefficient":"0.5","exponent":"0.5"}"#
        );
        let read = |json: &str| serde_json::from_str::<MarketImpactConfig>(json);
        assert_eq!(read(&json).unwrap(), tenth());
        assert_eq!(read(r#"{"max_share":"0.1"}"#).unwrap(), tenth());
    }

    #[test]
    fn reading_refuses_what_the_constructors_refuse_and_a_misspelt_setting() {
        let read = |json: &str| serde_json::from_str::<MarketImpactConfig>(json);
        assert!(read(r#"{"max_share":"2"}"#).is_err());
        assert!(read(r#"{"max_share":"0.1","window":{"secs":0,"nanos":0}}"#).is_err());
        assert!(read(r#"{"max_share":"0.1","exponant":"0.6"}"#).is_err());
    }
}
