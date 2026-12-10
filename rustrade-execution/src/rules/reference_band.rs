//! A band a venue computes around a reference price of its own, and checks orders and trades
//! against: [`ReferenceBand`], held in [`OrderRules::reference_band`](super::OrderRules).

use crate::{
    error::{ApiError, Bound, BoundsViolation, OrderError, OrderField},
    order::OrderKind,
};
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// A band around a reference price the venue works out itself, as opposed to a band a feed
/// publishes ready-made (see [`VenuePriceBand`](crate::market::VenuePriceBand)). Binance spot has
/// two, both built on the symbol's reference price: an entry band (`PERCENT_PRICE_BY_SIDE`) and an
/// execution range (its price range execution rule).
///
/// Each band is a pair of multipliers per side: the reference times `down` and times `up` bound
/// the prices it allows, both inclusive. A side or end whose multiplier is `None` is not bounded.
/// [`Default`] is no band at all.
///
/// While the instrument has no reference, neither band is enforced, as Binance does.
///
/// The Binance spot client's `load_rules_with_reference_bands` loads a symbol's whole band from
/// the venue; `load_rules` fills only the entry band, from the symbol's listing.
///
/// # Who enforces it
/// - [`OrderRules::check`](super::OrderRules::check) does not: it holds no reference price. A
///   caller that holds one it trusts checks the entry band with
///   [`OrderRules::check_reference_band`](super::OrderRules::check_reference_band).
/// - A [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) given these rules enforces both,
///   at the reference [`reference`](Self::reference) describes: see
///   [`MockExecutionConfig::order_rules`](crate::client::mock::MockExecutionConfig::order_rules).
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct ReferenceBand {
    /// The band an order's prices must lie in when it is placed or repriced: its limit price, and
    /// the trigger price of a stop or take-profit order, each against its own side's
    /// multipliers. Binance's `PERCENT_PRICE_BY_SIDE` (`-1013`).
    ///
    /// A market order has no price to check. Neither has a trailing order's trail: its
    /// activation price is not checked either, since the venue's rule for it is not known.
    #[serde(default)]
    pub entry: SideMultipliers,
    /// The range a taker's trades must be priced in: the reference times these, fixed when the
    /// order starts to take liquidity. A taker that would trade outside it stops: its unfilled
    /// quantity expires and the fills it already had stand. Binance's price range execution rule
    /// (`EXECUTION_RULE_PRICE_RANGE_EXCEEDED`).
    ///
    /// It bounds only an order that takes liquidity, not an order resting on the book that is
    /// filled later.
    #[serde(default)]
    pub execution: SideMultipliers,
    /// Where the reference comes from.
    #[serde(default)]
    pub reference: ReferenceSource,
}

impl ReferenceBand {
    /// A band with the entry band and execution range as given, its reference only as reported:
    /// set a computed one with [`with_reference`](Self::with_reference).
    pub fn new(entry: SideMultipliers, execution: SideMultipliers) -> Self {
        Self {
            entry,
            execution,
            reference: ReferenceSource::Reported,
        }
    }

    /// This band with [`reference`](Self::reference) as given.
    #[must_use]
    pub fn with_reference(self, reference: ReferenceSource) -> Self {
        Self { reference, ..self }
    }

    /// Whether this band bounds nothing: no multiplier is set on either band.
    pub fn is_off(&self) -> bool {
        self.entry.is_off() && self.execution.is_off()
    }

    /// Why a venue could not enforce this band as given, or `None` when it can: a multiplier that
    /// is not positive, a side whose `down` is above its `up` (so no price passes), or a
    /// [`ReferenceSource::TradeMean`] over an empty window or one too long for a timestamp to
    /// reach back across.
    pub fn problem(&self) -> Option<&'static str> {
        let sides = [
            self.entry.buy,
            self.entry.sell,
            self.execution.buy,
            self.execution.sell,
        ];
        if sides
            .iter()
            .flat_map(|side| [side.down, side.up])
            .flatten()
            .any(|multiplier| multiplier <= Decimal::ZERO)
        {
            return Some("a multiplier is not positive");
        }
        if sides
            .iter()
            .any(|side| matches!((side.down, side.up), (Some(down), Some(up)) if down > up))
        {
            return Some("a side's down multiplier is above its up multiplier");
        }
        if let ReferenceSource::TradeMean { window } = self.reference {
            if window.is_zero() {
                return Some("the trade mean's window is empty");
            }
            // A window that is no signed duration cannot be taken from a timestamp, so a venue
            // could not work out which trades it holds.
            if jiff::SignedDuration::try_from(window).is_err() {
                return Some("the trade mean's window is too long");
            }
        }
        None
    }

    /// Check the prices of an order of `kind` against the [`entry`](Self::entry) band at
    /// `reference`: its limit `price` and its trigger price, as described there.
    ///
    /// # Errors
    /// [`OrderError::Rejected`] with [`ApiError::OutsidePriceBand`], naming the field, the band's
    /// edge and the order's price, for the first price outside the band: the trigger price, then
    /// the limit price.
    ///
    /// `reference` must be positive: at zero or below, the band's edges are too, and refuse every
    /// positive price.
    pub fn check_entry<AssetKey, InstrumentKey>(
        &self,
        side: Side,
        kind: OrderKind,
        price: Option<Decimal>,
        reference: Decimal,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        // A match with no wildcard, so that a new `OrderKind` fails to compile until it is
        // classified here.
        let (limit_price, trigger_price) = match kind {
            OrderKind::Market => (None, None),
            OrderKind::Limit => (price, None),
            OrderKind::Stop { trigger_price } | OrderKind::TakeProfit { trigger_price } => {
                (None, Some(trigger_price))
            }
            OrderKind::StopLimit { trigger_price }
            | OrderKind::TakeProfitLimit { trigger_price } => (price, Some(trigger_price)),
            // The venue's rule for a trail and its activation price is not known.
            OrderKind::TrailingStop { .. } | OrderKind::TrailingStopLimit { .. } => (None, None),
            OrderKind::TrailingStopFixedLimit { .. } => (price, None),
            // Never placed.
            OrderKind::ConditionalUnresolved { .. } => (None, None),
        };
        let multipliers = self.entry.for_side(side);
        for (field, value) in [
            (OrderField::TriggerPrice, trigger_price),
            (OrderField::Price, limit_price),
        ] {
            if let Some(value) = value
                && let Some(violation) = multipliers.violation(field, reference, value)
            {
                return Err(OrderError::Rejected(ApiError::OutsidePriceBand(violation)));
            }
        }
        Ok(())
    }
}

/// Multipliers for each side of an order: [`ReferenceBand::entry`] and
/// [`ReferenceBand::execution`]. [`Default`] bounds neither side.
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct SideMultipliers {
    /// For a buy order (Binance's `bid` multipliers).
    #[serde(default)]
    pub buy: Multipliers,
    /// For a sell order (Binance's `ask` multipliers).
    #[serde(default)]
    pub sell: Multipliers,
}

impl SideMultipliers {
    /// Multipliers for a buy and for a sell as given.
    pub fn new(buy: Multipliers, sell: Multipliers) -> Self {
        Self { buy, sell }
    }

    /// The multipliers for an order on `side`.
    pub fn for_side(&self, side: Side) -> Multipliers {
        match side {
            Side::Buy => self.buy,
            Side::Sell => self.sell,
        }
    }

    /// Whether neither side is bounded.
    pub fn is_off(&self) -> bool {
        self.buy.is_off() && self.sell.is_off()
    }
}

/// The two ends of one side of a band, as multiples of the reference price. `None` leaves that
/// end open. [`Default`] leaves both open.
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct Multipliers {
    /// The lowest price allowed, as a multiple of the reference.
    #[serde(default)]
    pub down: Option<Decimal>,
    /// The highest price allowed, as a multiple of the reference.
    #[serde(default)]
    pub up: Option<Decimal>,
}

impl Multipliers {
    /// Both ends open.
    pub const OFF: Self = Self {
        down: None,
        up: None,
    };

    /// Multipliers with `down` and `up` as given.
    pub fn new(down: Option<Decimal>, up: Option<Decimal>) -> Self {
        Self { down, up }
    }

    /// Whether both ends are open.
    pub fn is_off(&self) -> bool {
        self.down.is_none() && self.up.is_none()
    }

    /// The lowest and highest price allowed at `reference`, each `None` where its end is open or
    /// the product is beyond a [`Decimal`]'s range (so beyond any price).
    pub fn bounds(&self, reference: Decimal) -> (Option<Decimal>, Option<Decimal>) {
        let at = |multiplier: Option<Decimal>| multiplier?.checked_mul(reference);
        (at(self.down), at(self.up))
    }

    /// Whether `price` lies within the bounds at `reference`, both inclusive.
    pub fn allows(&self, reference: Decimal, price: Decimal) -> bool {
        let (low, high) = self.bounds(reference);
        low.is_none_or(|low| price >= low) && high.is_none_or(|high| price <= high)
    }

    /// The bound `value` breaks at `reference`, as a [`BoundsViolation`] on `field`, or `None`
    /// when it lies within both.
    pub(crate) fn violation(
        &self,
        field: OrderField,
        reference: Decimal,
        value: Decimal,
    ) -> Option<BoundsViolation> {
        // The edge normalised, so a refusal names `50` rather than `50.0` for 0.5 × 100.
        let (low, high) = self.bounds(reference);
        if let Some(low) = low.filter(|low| value < *low) {
            return Some(BoundsViolation::new(
                field,
                Bound::Min,
                low.normalize(),
                value,
            ));
        }
        high.filter(|high| value > *high)
            .map(|high| BoundsViolation::new(field, Bound::Max, high.normalize(), value))
    }
}

/// Where a [`ReferenceBand`]'s reference price comes from.
///
/// A reference the feed reports (see
/// [`MarketObservation::reference`](crate::market::MarketObservation::reference)) always wins: once
/// one has been reported for an instrument, a
/// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) uses the latest report, an
/// unavailable one included, and no longer computes its own.
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceSource {
    /// Only a reference the feed reports. For a venue whose reference cannot be worked out from
    /// its trades (Binance's `EXTERNAL` calculation types: an index, a mid-price average, a fixed
    /// price). With no report, there is no reference and neither band is enforced.
    #[default]
    Reported,
    /// The plain mean of the instrument's trade prices, one per trade, not weighted by size,
    /// over the `window` up to now. Binance's `ARITHMETIC_MEAN`, `bucketCount × bucketWidthMs`
    /// (300 seconds for most symbols).
    ///
    /// Binance averages bucket by bucket and prorates the oldest bucket. A
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) averages the trades in the
    /// window `(now - window, now]` instead, so its reference can differ slightly from the
    /// venue's when the window's oldest trades are unevenly spread. With no trade in the window,
    /// there is no reference.
    TradeMean {
        /// How far back the mean reaches.
        window: Duration,
    },
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::error::UnindexedOrderError;
    use rust_decimal_macros::dec;

    /// Entry 0.5 to 1.2 for a buy and 0.8 to 2 for a sell; no execution range.
    fn band() -> ReferenceBand {
        ReferenceBand::new(
            SideMultipliers::new(
                Multipliers::new(Some(dec!(0.5)), Some(dec!(1.2))),
                Multipliers::new(Some(dec!(0.8)), Some(dec!(2))),
            ),
            SideMultipliers::default(),
        )
    }

    fn entry(side: Side, kind: OrderKind, price: Option<Decimal>) -> Option<BoundsViolation> {
        match band().check_entry::<(), ()>(side, kind, price, dec!(100)) {
            Ok(()) => None,
            Err(OrderError::Rejected(ApiError::OutsidePriceBand(violation))) => Some(violation),
            Err(other) => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_stop_s_trigger_price_is_checked_against_its_side() {
        let stop = OrderKind::Stop {
            trigger_price: dec!(79),
        };
        assert_eq!(
            entry(Side::Sell, stop, None),
            Some(BoundsViolation::new(
                OrderField::TriggerPrice,
                Bound::Min,
                dec!(80.0),
                dec!(79)
            ))
        );
        // The same price is within a buy's band.
        assert_eq!(entry(Side::Buy, stop, None), None);
    }

    #[test]
    fn a_stop_limit_s_trigger_is_checked_before_its_limit() {
        let kind = OrderKind::StopLimit {
            trigger_price: dec!(130),
        };
        let violation = entry(Side::Buy, kind, Some(dec!(40))).unwrap();
        assert_eq!(violation.field, OrderField::TriggerPrice);

        let violation = entry(Side::Buy, kind, Some(dec!(110))).unwrap();
        assert_eq!(violation.field, OrderField::TriggerPrice);

        let within = OrderKind::TakeProfitLimit {
            trigger_price: dec!(110),
        };
        let violation = entry(Side::Buy, within, Some(dec!(40))).unwrap();
        assert_eq!(
            violation,
            BoundsViolation::new(OrderField::Price, Bound::Min, dec!(50.0), dec!(40))
        );
    }

    #[test]
    fn a_market_order_and_a_trail_have_nothing_to_check() {
        assert_eq!(entry(Side::Buy, OrderKind::Market, Some(dec!(1))), None);
    }

    #[test]
    fn the_edges_are_inclusive() {
        assert_eq!(entry(Side::Buy, OrderKind::Limit, Some(dec!(50))), None);
        assert_eq!(entry(Side::Buy, OrderKind::Limit, Some(dec!(120))), None);
        assert!(entry(Side::Buy, OrderKind::Limit, Some(dec!(120.01))).is_some());
    }

    #[test]
    fn an_open_end_bounds_nothing() {
        let up_only = Multipliers::new(None, Some(dec!(1.15)));
        assert!(up_only.allows(dec!(100), dec!(0.01)));
        assert!(!up_only.allows(dec!(100), dec!(115.01)));
        assert_eq!(up_only.bounds(dec!(100)), (None, Some(dec!(115.00))));
    }

    /// Both ends bound, each inclusive.
    #[test]
    fn a_closed_side_allows_only_prices_between_its_ends() {
        let both = Multipliers::new(Some(dec!(0.8)), Some(dec!(1.2)));
        assert!(both.allows(dec!(100), dec!(80)));
        assert!(both.allows(dec!(100), dec!(100)));
        assert!(both.allows(dec!(100), dec!(120)));
        assert!(!both.allows(dec!(100), dec!(79.99)));
        assert!(!both.allows(dec!(100), dec!(120.01)));
    }

    /// A band takes its reference only as reported until told to compute one.
    #[test]
    fn a_new_band_s_reference_is_only_as_reported() {
        assert_eq!(band().reference, ReferenceSource::Reported);
    }

    /// One bounded side, on either band, is enough for a band to bound something.
    #[test]
    fn a_band_with_one_side_set_is_on() {
        let one = Multipliers::new(None, Some(dec!(1.5)));
        assert!(Multipliers::OFF.is_off());
        assert!(!one.is_off());
        assert!(!Multipliers::new(Some(dec!(0.5)), None).is_off());
        for sides in [
            SideMultipliers::new(one, Multipliers::OFF),
            SideMultipliers::new(Multipliers::OFF, one),
        ] {
            assert!(!sides.is_off(), "{sides:?}");
            assert!(!ReferenceBand::new(sides, SideMultipliers::default()).is_off());
            assert!(!ReferenceBand::new(SideMultipliers::default(), sides).is_off());
        }
    }

    #[test]
    fn a_band_that_cannot_be_enforced_says_why() {
        assert_eq!(band().problem(), None);
        assert!(ReferenceBand::default().is_off());
        assert!(!band().is_off());

        let negative = ReferenceBand::new(
            SideMultipliers::default(),
            SideMultipliers::new(Multipliers::new(Some(dec!(-1)), None), Multipliers::OFF),
        );
        assert_eq!(negative.problem(), Some("a multiplier is not positive"));

        let empty = band().with_reference(ReferenceSource::TradeMean {
            window: Duration::ZERO,
        });
        assert_eq!(empty.problem(), Some("the trade mean's window is empty"));
        let too_long = band().with_reference(ReferenceSource::TradeMean {
            window: Duration::MAX,
        });
        assert_eq!(
            too_long.problem(),
            Some("the trade mean's window is too long")
        );
    }

    #[test]
    fn the_refusal_names_the_band_s_edge() {
        let refused: UnindexedOrderError = band()
            .check_entry(Side::Buy, OrderKind::Limit, Some(dec!(40)), dec!(100))
            .unwrap_err();
        assert_eq!(
            refused.to_string(),
            "order rejected: outside the price band: price 40 is below the minimum 50"
        );
    }
}
