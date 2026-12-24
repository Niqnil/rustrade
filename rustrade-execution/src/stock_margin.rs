//! What a US stock margin account must keep as equity against each position: the requirement a
//! simulated venue checks an order, and the account, against.
//!
//! A requirement is a share of a position's value, which may depend on the stock's price and on
//! which side the position is, and for a short may not fall below an amount per share.
//! [`StockMarginRequirement::finra_minimum`] gives the minimums FINRA Rule 4210(c) sets. A
//! broker's own ("house") requirements are usually higher, and change: build them from
//! [`MarginBand`]s.

use rust_decimal::Decimal;
use rustrade_instrument::Side;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The requirement on a stock priced at [`from_price`](Self::from_price) or more, up to the next
/// band of its [`MarginSchedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub struct StockMarginRequirement {
    /// The requirement on shares held.
    pub long: MarginSchedule,
    /// The requirement on shares owed.
    pub short: MarginSchedule,
}

impl StockMarginRequirement {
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

    /// The equity a position of `shares` must be backed by at `price`, held for
    /// [`Side::Buy`] and owed for [`Side::Sell`].
    pub fn required(&self, side: Side, shares: Decimal, price: Decimal) -> Decimal {
        let schedule = match side {
            Side::Buy => &self.long,
            Side::Sell => &self.short,
        };
        shares * schedule.per_share(price)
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
}
