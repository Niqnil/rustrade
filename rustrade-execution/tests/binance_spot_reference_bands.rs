//! Binance Spot reference-price bands against testnet: `load_rules_with_reference_bands` reads
//! each symbol's entry band, execution range and reference calculation as the venue publishes
//! them. Read-only: it places no order.
//!
//! # Prerequisites
//!
//! `BINANCE_API_KEY` / `BINANCE_SECRET_KEY` set for a Binance Spot testnet account (see
//! `.env.template`). The requests are public; the client only needs the keys to be built.
//!
//! # Running
//!
//! ```bash
//! (set -a; . ./.env; set +a; cargo test -p rustrade-execution --features binance \
//!     --test binance_spot_reference_bands -- --ignored)
//! ```
//!
//! Hardcoded to testnet, and `#[ignore]`d, so CI, which has no testnet credentials, does not run
//! it.

#![cfg(feature = "binance")]
// Integration tests: unwrap/expect produce clear panic messages identifying the
// failed assertion, which is the desired behavior in test code.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use rust_decimal_macros::dec;
use rustrade_execution::{
    client::{
        ExecutionClient,
        binance::{BinanceSpot, BinanceSpotConfig},
    },
    rules::{Multipliers, ReferenceSource, SideMultipliers},
};
use rustrade_instrument::instrument::name::InstrumentNameExchange;
use std::time::Duration;

fn client() -> BinanceSpot {
    let api_key = std::env::var("BINANCE_API_KEY").expect("BINANCE_API_KEY env var required");
    let secret_key =
        std::env::var("BINANCE_SECRET_KEY").expect("BINANCE_SECRET_KEY env var required");
    let config = BinanceSpotConfig::testnet(api_key, secret_key);
    assert!(config.testnet, "this test must run on testnet");
    BinanceSpot::new(config)
}

/// BTCUSDT carries Binance's common configuration on testnet: an entry band of 0.5 to 1.2 for a
/// buy and 0.8 to 2 for a sell, an execution range of 0.85 to 1.15, and a reference worked out
/// by the matching engine over 80 buckets of 3.75 s. ETHBTC has an execution range of its own.
#[tokio::test]
#[ignore]
async fn the_bands_load_as_testnet_publishes_them() {
    let names = ["BTCUSDT", "ETHBTC"].map(InstrumentNameExchange::new);

    let loaded = client()
        .load_rules_with_reference_bands(&names)
        .await
        .expect("the bands load");

    let btcusdt = loaded[&names[0]].reference_band;
    assert_eq!(
        btcusdt.entry,
        SideMultipliers::new(
            Multipliers::new(Some(dec!(0.5)), Some(dec!(1.2))),
            Multipliers::new(Some(dec!(0.8)), Some(dec!(2))),
        )
    );
    let range = Multipliers::new(Some(dec!(0.85)), Some(dec!(1.15)));
    assert_eq!(btcusdt.execution, SideMultipliers::new(range, range));
    assert_eq!(
        btcusdt.reference,
        ReferenceSource::TradeMean {
            window: Duration::from_secs(300)
        }
    );

    let ethbtc = loaded[&names[1]].reference_band;
    assert!(!ethbtc.execution.is_off(), "{ethbtc:?}");
    for (name, rules) in &loaded {
        assert_eq!(rules.reference_band.problem(), None, "{name}");
    }
}
