#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
#![warn(
    unused,
    clippy::cognitive_complexity,
    unused_crate_dependencies,
    unused_extern_crates,
    clippy::unused_self,
    clippy::useless_let_if_seq,
    missing_debug_implementations,
    rust_2018_idioms
)]
// Inherited from the barter-rs upstream: the generic, trait-heavy public API legitimately produces
// complex nested types and many-argument constructors, and `type_alias_bounds` fires on
// documentation-bearing alias bounds kept intentionally. Denying these adds churn without improving
// the API.
#![allow(clippy::type_complexity, clippy::too_many_arguments, type_alias_bounds)]
// Clippy 1.99 checks each field's span rather than the whole expression's, so the
// `Self { field: field }` that `derive_more::Constructor` expands to is reported at our own
// field declarations. Remove once rust-lang/rust-clippy#17525 is fixed in a stable release.
#![allow(clippy::redundant_field_names)]

//! # rustrade-instrument
//! The exchange, instrument and asset data structures shared by the rustrade crates, the indexes
//! that map them to compact keys, and related utilities such as trading calendars and corporate
//! actions.
//!
//! ## Examples
//! See the [`rustrade` examples](https://github.com/Niqnil/rustrade/tree/main/rustrade/examples).

use derive_more::Constructor;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};

/// This crate's version, as set in its `Cargo.toml`.
///
/// Record it beside anything you store that this crate computed, so you can tell when the library
/// that produced it has changed and rebuild or refuse what it stored. Your own code cannot read a
/// dependency's version: `env!("CARGO_PKG_VERSION")` there gives your crate's version, not this
/// one's.
///
/// It changes on every release, including releases that leave this crate's behaviour as it was.
/// A build from a git checkout between releases reports the last release's version, even where
/// behaviour has changed since.
///
/// ```
/// // A doctest builds with this crate's own Cargo.toml values, so both name the same version.
/// assert_eq!(rustrade_instrument::VERSION, env!("CARGO_PKG_VERSION"));
/// ```
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Defines a global [`ExchangeId`](exchange::ExchangeId) enum covering all exchanges.
pub mod exchange;

/// [`Asset`](asset::Asset) related data structures.
///
/// eg/ `AssetKind`, `AssetNameInternal`, etc.
pub mod asset;

/// [`Instrument`](instrument::Instrument) related data structures.
///
/// eg/ `InstrumentKind`, `OptionContract``, etc.
pub mod instrument;

/// Indexed collection of exchanges, assets, and instruments. Provides a builder utility for
/// indexing non-indexed collections.
pub mod index;

// Documented in the module itself: an outer doc comment here would resolve its intra-doc links
// from the crate root.
pub mod calendar;

// Documented in the module itself, as `calendar` is.
pub mod zone;

// Documented in the module itself, as `calendar` is.
pub mod epoch_millis;

/// Corporate-action market facts (e.g. stock splits) and date-resolution helpers.
///
/// eg/ `CorporateActionKind`, `split_effective_instant`, etc.
pub mod corporate_action;

/// Interactive Brokers support types (behind `ibkr` feature).
#[cfg(feature = "ibkr")]
pub mod ibkr;

// Documented in the module itself: an outer doc comment here would resolve its intra-doc links
// from the crate root.
#[cfg(feature = "hyperliquid")]
pub mod hyperliquid;

/// A keyed value.
///
/// eg/ Keyed<InstrumentIndex, Instrument>
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Constructor,
)]
pub struct Keyed<Key, Value> {
    pub key: Key,
    pub value: Value,
}

impl<Key, Value> AsRef<Value> for Keyed<Key, Value> {
    fn as_ref(&self) -> &Value {
        &self.value
    }
}

impl<Key, Value> Display for Keyed<Key, Value>
where
    Key: Display,
    Value: Display,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}, {}", self.key, self.value)
    }
}

/// Instrument Underlying containing a base and quote asset.
///
/// eg/ Underlying { base: "btc", quote: "usdt" }
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct Underlying<AssetKey> {
    pub base: AssetKey,
    pub quote: AssetKey,
}

impl<AssetKey> Underlying<AssetKey> {
    pub fn new<A>(base: A, quote: A) -> Self
    where
        A: Into<AssetKey>,
    {
        Self {
            base: base.into(),
            quote: quote.into(),
        }
    }

    /// Which asset of this pair `asset`, a fee's asset, is: [`FeeAsset::Quote`],
    /// [`FeeAsset::Base`], or [`FeeAsset::Other`] for a third asset, such as BNB. Compared with
    /// [`SameAsset`](asset::SameAsset), so on unindexed keys a fee spelled unlike the base or quote
    /// (`BTC` and `btc`) is still that asset. Quote is checked first, which matters only for a pair
    /// whose base and quote are one asset: a fee in it is then [`FeeAsset::Quote`], already in
    /// quote. A caller that asks only whether a fee left the base compares it with the base
    /// directly by [`SameAsset`](asset::SameAsset).
    pub fn classify(&self, asset: &AssetKey) -> FeeAsset
    where
        AssetKey: asset::SameAsset,
    {
        if asset.is_same_asset(&self.quote) {
            FeeAsset::Quote
        } else if asset.is_same_asset(&self.base) {
            FeeAsset::Base
        } else {
            FeeAsset::Other
        }
    }
}

/// Which asset of an instrument's [`Underlying`] a fee was charged in: see
/// [`Underlying::classify`].
///
/// Not `#[non_exhaustive]`: `Other` covers every asset that is neither base nor quote, so no
/// variant can be added, and a `match` should name all three.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum FeeAsset {
    /// The base asset: the fee leaves the quantity a spot fill delivers, and is worth its quantity
    /// times the fill's price in quote.
    Base,
    /// The quote asset: the fee is already in quote.
    Quote,
    /// A third asset, such as BNB: valuing the fee in quote needs that asset's price.
    Other,
}

/// [`Side`] of a trade or position - Buy or Sell.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Deserialize, Serialize)]
pub enum Side {
    #[serde(alias = "buy", alias = "BUY", alias = "b")]
    Buy,
    #[serde(alias = "sell", alias = "SELL", alias = "s")]
    Sell,
}

impl Display for Side {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Side::Buy => "buy",
                Side::Sell => "sell",
            }
        )
    }
}

/// Test fixtures. Behind the `test-utils` feature, which dependents enable only for their tests:
/// the fixtures hard-code names and assets and are not part of the supported API.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils {
    use crate::{
        Underlying,
        asset::{
            Asset, ExchangeAsset,
            name::{AssetNameExchange, AssetNameInternal},
        },
        exchange::ExchangeId,
        instrument::{
            Instrument,
            kind::InstrumentKind,
            name::{InstrumentNameExchange, InstrumentNameInternal},
            quote::InstrumentQuoteAsset,
        },
    };

    pub fn exchange_asset(exchange: ExchangeId, symbol: &str) -> ExchangeAsset<Asset> {
        ExchangeAsset {
            exchange,
            asset: asset(symbol),
        }
    }

    pub fn asset(symbol: &str) -> Asset {
        Asset {
            name_internal: AssetNameInternal::from(symbol),
            name_exchange: AssetNameExchange::from(symbol),
        }
    }

    pub fn instrument(
        exchange: ExchangeId,
        base: &str,
        quote: &str,
    ) -> Instrument<ExchangeId, Asset> {
        let name_exchange = InstrumentNameExchange::from(format!("{base}_{quote}"));
        let name_internal =
            InstrumentNameInternal::new_from_exchange(exchange, name_exchange.clone());
        let base_asset = asset(base);
        let quote_asset = asset(quote);

        Instrument::new(
            exchange,
            name_internal,
            name_exchange,
            Underlying::new(base_asset, quote_asset),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        )
    }

    #[cfg(feature = "test-utils")]
    pub mod logs;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asset::name::AssetNameExchange;

    fn btc_usdt() -> Underlying<AssetNameExchange> {
        Underlying::new("btc", "usdt")
    }

    #[test]
    fn classify_names_the_side_of_the_pair_in_any_ascii_case() {
        let pair = btc_usdt();
        for (asset, expected) in [
            ("btc", FeeAsset::Base),
            ("BTC", FeeAsset::Base),
            ("usdt", FeeAsset::Quote),
            ("USDT", FeeAsset::Quote),
            ("BNB", FeeAsset::Other),
        ] {
            assert_eq!(
                pair.classify(&AssetNameExchange::new(asset)),
                expected,
                "{asset}"
            );
        }
    }

    /// Quote is checked first.
    #[test]
    fn classify_calls_an_asset_both_sides_are_the_quote() {
        let pair = Underlying::new("usd", "USD");
        assert_eq!(
            pair.classify(&AssetNameExchange::new("usd")),
            FeeAsset::Quote
        );
    }
}
