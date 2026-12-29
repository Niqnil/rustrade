//! Option Greeks subscription type.
//!
//! This module defines the [`OptionGreeks`](crate::subscription::greeks::OptionGreeks) data type for option analytics
//! (delta, gamma, theta, vega, rho, implied volatility).
//!
//! Unlike other subscription types in this module, Greeks are typically
//! computed by the exchange/broker from live market data rather than being
//! raw market data themselves.

use rust_decimal::prelude::ToPrimitive;
use rustrade_instrument::corporate_action::SplitRatio;
use serde::{Deserialize, Serialize};

/// Option Greeks values.
///
/// All fields are optional because the data source may not return all Greeks
/// depending on the contract type, market state, or subscription level.
///
/// # Fields
///
/// - `delta`: Rate of change of option price with respect to underlying price
/// - `gamma`: Rate of change of delta with respect to underlying price
/// - `theta`: Rate of change of option price with respect to time (per day)
/// - `vega`: Rate of change of option price with respect to volatility
/// - `rho`: Rate of change of option price with respect to the risk-free interest rate. `None`
///   wherever the source does not publish it, which today includes IBKR and Massive
/// - `implied_volatility`: Market-implied volatility
/// - `theoretical_price`: Model price computed by the exchange/broker
/// - `underlying_price`: Current underlying price used in computation
///
/// # Note on Precision
///
/// Values are stored as `f64` rather than `Decimal` because Greeks are
/// analytics (not monetary values) and the precision loss is acceptable.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct OptionGreeks {
    pub delta: Option<f64>,
    pub gamma: Option<f64>,
    pub theta: Option<f64>,
    pub vega: Option<f64>,
    pub rho: Option<f64>,
    pub implied_volatility: Option<f64>,
    pub theoretical_price: Option<f64>,
    pub underlying_price: Option<f64>,
}

impl OptionGreeks {
    /// Returns true if at least one Greek (delta, gamma, theta, vega, rho, or
    /// implied volatility) is present.
    ///
    /// Does NOT consider `theoretical_price` or `underlying_price` — a tick
    /// containing only those fields is treated as having no Greek data.
    pub fn has_any_greek(&self) -> bool {
        self.delta.is_some()
            || self.gamma.is_some()
            || self.theta.is_some()
            || self.vega.is_some()
            || self.rho.is_some()
            || self.implied_volatility.is_some()
    }

    /// These greeks restated for a stock split of `ratio` that adjusts the option in place: the
    /// strike divided by `ratio`, the contracts multiplied by it, the contract size unchanged.
    ///
    /// Everything counted in money per share (`theta`, `vega`, `rho`, `theoretical_price`,
    /// `underlying_price`) is divided by `ratio`. `gamma`, the change in `delta` for a move of one
    /// in a share price that is now smaller, is multiplied by it. `delta` and `implied_volatility`
    /// do not change. These follow from the adjustment alone, whatever model the source used.
    #[must_use]
    pub fn after_split(&self, ratio: SplitRatio) -> Self {
        // Always `Some`: every positive `Decimal` is a finite, non-zero `f64`.
        let ratio = ratio.get().to_f64();
        let divided = |value: Option<f64>| Some(value? / ratio?);
        Self {
            delta: self.delta,
            gamma: self.gamma.zip(ratio).map(|(gamma, ratio)| gamma * ratio),
            theta: divided(self.theta),
            vega: divided(self.vega),
            rho: divided(self.rho),
            implied_volatility: self.implied_volatility,
            theoretical_price: divided(self.theoretical_price),
            underlying_price: divided(self.underlying_price),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn option_greeks_default_has_no_values() {
        let greeks = OptionGreeks::default();
        assert!(!greeks.has_any_greek());
    }

    #[test]
    fn option_greeks_partial_has_any_greek() {
        let greeks = OptionGreeks {
            delta: Some(0.55),
            ..Default::default()
        };
        assert!(greeks.has_any_greek());
    }

    #[test]
    fn option_greeks_full_has_any_greek() {
        let greeks = OptionGreeks {
            delta: Some(0.55),
            gamma: Some(0.02),
            theta: Some(-0.05),
            vega: Some(0.15),
            rho: Some(0.01),
            implied_volatility: Some(0.25),
            theoretical_price: Some(5.50),
            underlying_price: Some(150.0),
        };
        assert!(greeks.has_any_greek());
    }

    #[test]
    fn option_greeks_rho_only_has_any_greek() {
        let greeks = OptionGreeks {
            rho: Some(0.01),
            ..Default::default()
        };
        assert!(greeks.has_any_greek());
    }

    #[test]
    fn option_greeks_serialised_before_rho_existed_still_deserialise() {
        // Persisted greeks written before the field was added carry no `rho` key at all; they must
        // still decode, as an explicit unknown rather than a zero.
        let greeks: OptionGreeks = serde_json::from_str(
            r#"{"delta":0.5,"gamma":null,"theta":null,"vega":null,
                "implied_volatility":null,"theoretical_price":null,"underlying_price":null}"#,
        )
        .unwrap();
        assert_eq!(greeks.rho, None);
        assert_eq!(greeks.delta, Some(0.5));
    }

    #[test]
    fn option_greeks_price_only_has_no_greek() {
        let greeks = OptionGreeks {
            theoretical_price: Some(5.50),
            underlying_price: Some(150.0),
            ..Default::default()
        };
        assert!(!greeks.has_any_greek());
    }

    #[test]
    fn option_greeks_after_a_split_scale_by_what_each_is_counted_in() {
        let ratio = SplitRatio::new(rust_decimal::Decimal::from(4)).unwrap();
        let before = OptionGreeks {
            delta: Some(0.5),
            gamma: Some(0.25),
            theta: Some(-2.0),
            vega: Some(8.0),
            rho: Some(6.0),
            implied_volatility: Some(0.3),
            theoretical_price: Some(12.0),
            underlying_price: Some(100.0),
        };
        assert_eq!(
            before.after_split(ratio),
            OptionGreeks {
                delta: Some(0.5),
                gamma: Some(1.0),
                theta: Some(-0.5),
                vega: Some(2.0),
                rho: Some(1.5),
                implied_volatility: Some(0.3),
                theoretical_price: Some(3.0),
                underlying_price: Some(25.0),
            }
        );
        assert_eq!(
            OptionGreeks::default().after_split(ratio),
            OptionGreeks::default()
        );
    }
}
