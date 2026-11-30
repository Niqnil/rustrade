use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// `FutureContract` specification containing all the information needed to fully identify a
/// future instrument.
///
/// # Type Parameters
/// * `AssetKey` - Type used to identify the settlement asset for the option contract.
///
/// # Fields
/// * `contract_size` - Multiplier that determines how many of the underlying asset the contract represents.
/// * `settlement_asset` - Asset used for settlement when the future expires.
/// * `expiry` - The date and time when the future expires.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct FutureContract<AssetKey> {
    pub contract_size: Decimal,
    pub settlement_asset: AssetKey,
    #[serde(with = "chrono::serde::ts_milliseconds")]
    pub expiry: DateTime<Utc>,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn future(expiry: &str) -> FutureContract<String> {
        FutureContract {
            contract_size: dec!(1),
            settlement_asset: "usd".to_string(),
            expiry: expiry.parse().unwrap(),
        }
    }

    #[test]
    fn the_expiry_is_written_as_whole_milliseconds_since_the_epoch() {
        let json = serde_json::to_value(future("2026-12-25T08:00:00.999999Z")).unwrap();
        assert_eq!(json["expiry"], serde_json::json!(1_798_185_600_999_i64));

        let back: FutureContract<String> = serde_json::from_value(json).unwrap();
        assert_eq!(back, future("2026-12-25T08:00:00.999Z"));
    }

    #[test]
    fn an_expiry_that_is_not_whole_milliseconds_is_refused() {
        let with_expiry = |expiry: serde_json::Value| {
            let mut json = serde_json::to_value(future("2026-12-25T08:00:00Z")).unwrap();
            json["expiry"] = expiry;
            serde_json::from_value::<FutureContract<String>>(json)
        };
        // The integer form reads back, so the refusals below are about the expiry alone.
        assert!(with_expiry(serde_json::json!(1_798_185_600_000_i64)).is_ok());

        for expiry in [
            serde_json::json!("2026-12-25T08:00:00Z"),
            serde_json::json!(1.5e12),
            serde_json::json!("1798185600000"),
        ] {
            assert!(with_expiry(expiry.clone()).is_err(), "{expiry}");
        }
    }

    #[test]
    fn an_expiry_before_the_epoch_rounds_down_to_the_millisecond() {
        // Half a millisecond before the epoch is written as -1, the millisecond that holds it.
        let json = serde_json::to_value(future("1969-12-31T23:59:59.9995Z")).unwrap();
        assert_eq!(json["expiry"], serde_json::json!(-1));

        let back: FutureContract<String> = serde_json::from_value(json).unwrap();
        assert_eq!(back, future("1969-12-31T23:59:59.999Z"));
    }
}
