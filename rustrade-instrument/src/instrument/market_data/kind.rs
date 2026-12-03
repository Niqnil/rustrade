use crate::instrument::kind::option::{OptionExercise, OptionKind};
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};

/// Defines the type of [`MarketDataInstrument`](super::MarketDataInstrument) which is being
/// traded on a given `base_quote` market.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataInstrumentKind {
    #[default]
    Spot,
    Perpetual,
    Future(MarketDataFutureContract),
    Option(MarketDataOptionContract),
    /// Contract-for-difference.
    ///
    /// A unit variant, unlike its [`InstrumentKind::Cfd`](crate::instrument::kind::InstrumentKind)
    /// counterpart: a CFD has no expiry or strike to bind a subscription on, and the market-data
    /// twin needs neither `contract_size` nor `settlement_asset` (both are execution-side
    /// concerns). Shaped like `Perpetual` for exactly that reason.
    ///
    /// Kept distinct from `Spot` rather than folded into it, because a single connector can serve
    /// both a spot instrument and a CFD on the same `(exchange, base, quote)` — IBKR's `secType`
    /// `STK` vs `CFD` being the concrete case. Folded, subscription binding would resolve to
    /// whichever of the two iterated first.
    Cfd,
}

impl Display for MarketDataInstrumentKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                MarketDataInstrumentKind::Spot => "spot".to_string(),
                MarketDataInstrumentKind::Perpetual => "perpetual".to_string(),
                MarketDataInstrumentKind::Cfd => "cfd".to_string(),
                MarketDataInstrumentKind::Future(contract) => format!(
                    "future_{}-UTC",
                    jiff::tz::Offset::UTC.to_datetime(contract.expiry).date()
                ),
                MarketDataInstrumentKind::Option(contract) => format!(
                    "option_{}_{}_{}-UTC_{}",
                    contract.kind,
                    contract.exercise,
                    jiff::tz::Offset::UTC.to_datetime(contract.expiry).date(),
                    contract.strike,
                ),
            }
        )
    }
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Deserialize, Serialize)]
pub struct MarketDataFutureContract {
    #[serde(with = "crate::epoch_millis")]
    pub expiry: Timestamp,
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Deserialize, Serialize)]
pub struct MarketDataOptionContract {
    pub kind: OptionKind,
    pub exercise: OptionExercise,
    #[serde(with = "crate::epoch_millis")]
    pub expiry: Timestamp,
    pub strike: Decimal,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn expiry() -> Timestamp {
        "2026-11-20T21:00:00.5Z".parse().unwrap()
    }

    fn option() -> MarketDataInstrumentKind {
        MarketDataInstrumentKind::Option(MarketDataOptionContract {
            kind: OptionKind::Put,
            exercise: OptionExercise::American,
            expiry: expiry(),
            strike: dec!(700.5),
        })
    }

    fn future() -> MarketDataInstrumentKind {
        MarketDataInstrumentKind::Future(MarketDataFutureContract { expiry: expiry() })
    }

    #[test]
    fn a_dated_kind_is_named_by_its_utc_expiry_date() {
        assert_eq!(future().to_string(), "future_2026-11-20-UTC");
        assert_eq!(
            option().to_string(),
            "option_put_american_2026-11-20-UTC_700.5"
        );
    }

    #[test]
    fn a_dated_kind_writes_its_expiry_as_whole_milliseconds_since_the_epoch() {
        for kind in [future(), option()] {
            let json = serde_json::to_value(&kind).unwrap();
            let contract = json.as_object().unwrap().values().next().unwrap();
            assert_eq!(
                contract["expiry"],
                serde_json::json!(1_795_208_400_500_i64),
                "{json}"
            );

            let back: MarketDataInstrumentKind = serde_json::from_value(json).unwrap();
            assert_eq!(back, kind);
        }
    }
}
