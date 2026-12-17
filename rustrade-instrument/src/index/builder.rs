use crate::{
    Keyed,
    asset::{Asset, AssetIndex, ExchangeAsset},
    exchange::{ExchangeId, ExchangeIndex},
    index::{
        IndexedInstruments, asset_key, error::IndexError, find_asset_by_exchange_and_name_internal,
        find_exchange_by_exchange_id, instrument_key,
    },
    instrument::{Instrument, InstrumentIndex, spec::OrderQuantityUnits},
};
use rust_decimal::Decimal;
use smol_str::StrExt;
use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct IndexedInstrumentsBuilder {
    exchanges: Vec<ExchangeId>,
    instruments: Vec<Instrument<ExchangeId, Asset>>,
    assets: Vec<ExchangeAsset<Asset>>,
}

impl IndexedInstrumentsBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an [`Instrument`], together with the exchanges and assets it implies.
    ///
    /// Nothing is validated here — duplicates are tolerated and de-duplicated, and every invariant
    /// (unique `name_internal`, positive contract multipliers, resolvable asset references) is
    /// enforced by [`Self::try_build`].
    ///
    /// # What a `data_venue` registers, and what it deliberately does not
    /// An instrument carrying a [`DataVenue`](crate::instrument::data_venue::DataVenue) registers
    /// **two** exchanges — the one it executes on and the one it is priced on. So
    /// [`IndexedInstruments::exchanges`] is wider than the set of `Instrument::exchange` values, and
    /// a data-only venue receives the [`ExchangeIndex`] it needs in order to carry connectivity
    /// state; without one, the first market event from that venue has no state to resolve.
    ///
    /// Its **assets are not registered**. Every asset an instrument implies — underlying base and
    /// quote, settlement asset, and any `OrderQuantityUnits::Asset` — is registered against the
    /// *execution* venue alone, so a data-only venue contributes zero entries to
    /// [`IndexedInstruments::assets`]. An [`ExchangeAsset`] keys balance state, and a venue that
    /// only publishes prices holds no balance to key.
    ///
    /// That asymmetry is load bearing in both directions, and worth knowing before relying on
    /// either half:
    /// - It is why a data-only venue seeds no phantom balances it could never report, and why the
    ///   asset index space is not doubled for every dual-venue instrument.
    /// - It is also why any lookup that reaches an instrument *through* its assets cannot honour a
    ///   data venue. `index_market_data_subscription_batches` is the one in tree: asked for a data
    ///   venue it fails with an asset-index error, and asked for the execution venue it succeeds
    ///   with the correct instrument index against the wrong feed.
    pub fn add_instrument(mut self, instrument: Instrument<ExchangeId, Asset>) -> Self {
        // Add ExchangeId
        self.exchanges.push(instrument.exchange);

        // Add the market-data venue, when the instrument is priced somewhere other than where it
        // is executed. Registering it is what gives a data-only venue an `ExchangeIndex`, and
        // therefore an entry in `ConnectivityStates` -- without which the first market event from
        // that venue hits a missing-exchange lookup.
        //
        // Its ASSETS are deliberately NOT registered. An `ExchangeAsset` keys balance state
        // (`generate_empty_indexed_asset_states`), and a data-only venue holds no balances: it
        // publishes prices and has no account. Registering them would seed phantom balances for a
        // venue that can never report one, and double the asset index space for every dual-venue
        // instrument. The instrument's own asset keys resolve against its execution venue, which
        // is where its balances actually live.
        if let Some(data_venue) = &instrument.data_venue {
            self.exchanges.push(data_venue.exchange);
        }

        // Add Underlying base
        self.assets.push(ExchangeAsset::new(
            instrument.exchange,
            instrument.underlying.base.clone(),
        ));

        // Add Underlying quote
        self.assets.push(ExchangeAsset::new(
            instrument.exchange,
            instrument.underlying.quote.clone(),
        ));

        // Add the settlement asset for every kind that has one (all but Spot)
        if let Some(settlement_asset) = instrument.kind.settlement_asset() {
            self.assets.push(ExchangeAsset::new(
                instrument.exchange,
                settlement_asset.clone(),
            ));
        }

        // Add Instrument OrderQuantityUnits if it's defined in asset units
        // --> likely a duplicate asset, but if so will be filtered during Self::build()
        if let Some(spec) = instrument.spec.as_ref()
            && let OrderQuantityUnits::Asset(asset) = &spec.quantity.unit
        {
            self.assets
                .push(ExchangeAsset::new(instrument.exchange, asset.clone()));
        }

        // Add Instrument
        self.instruments.push(instrument);

        self
    }

    /// Registers an asset that no added [`Instrument`] implies, together with its exchange.
    ///
    /// This is for an asset the account holds or pays with but does not trade. An example is
    /// BNB on Binance spot with "pay fees with BNB" turned on: fills report their fee in BNB, and
    /// the account reports a BNB balance. Once it is registered, fees and balances in that asset
    /// index like any other, and the engine keeps a balance for it.
    ///
    /// A fee charged in such an asset is neither the instrument's base nor its quote, so the
    /// execution indexer gives it no quote equivalent (`AssetFees::fees_quote` is `None`). The
    /// `rustrade` engine values the fee when it also has a spot instrument pairing the asset with
    /// the fill's quote, such as `BNBUSDT`, with a price. The asset's balance is not valued.
    ///
    /// Pass the venue that holds the balance, the **execution** venue. An asset registers balance
    /// state on its exchange, so registering one on a data-only venue seeds a balance that venue
    /// can never report (see [`Self::add_instrument`]).
    ///
    /// Assets are validated and indexed by [`Self::try_build`] the same way whichever method added
    /// them:
    /// - An exact duplicate of an asset an instrument implies is removed.
    /// - A name that conflicts with another asset on the same exchange fails the build, such as the
    ///   same `name_internal` with a different `name_exchange`, or an exchange name differing only
    ///   in case.
    /// - [`AssetIndex`] values are assigned after sorting, so registering an asset can change the
    ///   indices of others. Resolve indices from the built [`IndexedInstruments`], never hard-code
    ///   them.
    ///
    /// A balance snapshot or update a venue reports for an asset that is not registered, by this
    /// method or by an instrument, is not tracked: the execution manager drops it, logging the
    /// first one for each asset at `warn!`. Register every asset whose balance matters, such as a
    /// fee asset.
    pub fn add_asset(mut self, asset: ExchangeAsset<Asset>) -> Self {
        self.exchanges.push(asset.exchange);
        self.assets.push(asset);
        self
    }

    /// Builds an [`IndexedInstruments`], panicking if the added [`Instrument`]s are not a valid
    /// collection.
    ///
    /// # Panics
    /// Panics if two added `Instrument`s share an
    /// [`InstrumentNameInternal`](crate::instrument::name::InstrumentNameInternal), if two on one
    /// exchange share an
    /// [`InstrumentNameExchange`](crate::instrument::name::InstrumentNameExchange), if two distinct
    /// assets on one exchange share an
    /// [`AssetNameInternal`](crate::asset::name::AssetNameInternal), or if any added `Instrument`
    /// carries a non-positive `contract_size` — see [`Self::try_build`], which returns each as an
    /// [`IndexError`] instead.
    pub fn build(self) -> IndexedInstruments {
        // Deliberate panic: `build` is the infallible convenience over `try_build`, and every
        // failure it can raise is a caller error that must not be silently tolerated (see
        // `try_build`'s rustdoc). Panics with the error's `Display`, not `expect`'s `Debug`, so
        // the operator reads the offending instrument rather than a quoted struct dump.
        #[allow(clippy::panic)] // Documented in this method's `# Panics` section.
        self.try_build()
            .unwrap_or_else(|error| panic!("failed to build IndexedInstruments: {error}"))
    }

    /// Builds an [`IndexedInstruments`], returning an [`IndexError`] if the added [`Instrument`]s
    /// are not a valid collection.
    ///
    /// # Errors
    /// Returns [`IndexError::DuplicateInstrumentNameInternal`] if two added `Instrument`s share an
    /// [`InstrumentNameInternal`](crate::instrument::name::InstrumentNameInternal),
    /// [`IndexError::DuplicateInstrumentNameExchange`] if two on one exchange share an
    /// [`InstrumentNameExchange`](crate::instrument::name::InstrumentNameExchange) ignoring ASCII
    /// case, [`IndexError::DuplicateAssetNameInternal`] if two distinct assets on one exchange share
    /// an [`AssetNameInternal`](crate::asset::name::AssetNameInternal),
    /// [`IndexError::DuplicateAssetNameExchange`] if two distinct assets on one exchange share an
    /// [`AssetNameExchange`](crate::asset::name::AssetNameExchange) ignoring ASCII case, or
    /// [`IndexError::InvalidContractSize`] if any added `Instrument` carries a non-positive
    /// `contract_size`.
    ///
    /// `InstrumentNameInternal` must be unique across the collection: downstream state maps are
    /// keyed on it while being read **positionally** by [`InstrumentIndex`], so a duplicate
    /// collapses two instruments into one map entry and silently shifts every index past the
    /// collision onto the wrong instrument — attaching positions, PnL and orders to the wrong
    /// place, with no error until the final index panics. Note that the `Instrument` dedup below
    /// does **not** cover this: it removes only instruments that are equal in *every* field, so
    /// two genuinely different instruments that merely share a name survive it.
    ///
    /// `(exchange, name_exchange)` must be unique too: it is how a venue names an instrument, so it
    /// is what every venue-sourced order, fill and position is resolved by. Two instruments
    /// sharing it, such as a spot and a CFD both named `AAPL` on one venue, would leave each of
    /// those lookups to pick one of the two arbitrarily. Register each on the name that venue
    /// distinguishes it by (IBKR's `AAPL` and `AAPL.CFD`, say); two instruments a venue reports
    /// under one name cannot be represented.
    ///
    /// Both exchange-side names are unique **ignoring ASCII case**, for instruments and assets
    /// alike, because the execution lookup that resolves a venue's name ignores case: venues and
    /// clients do not always spell a name the way it was registered (`usd` against `USD`). Two
    /// names that differ only in case are therefore one name, and registering both is rejected
    /// rather than left for a lookup to pick one.
    pub fn try_build(mut self) -> Result<IndexedInstruments, IndexError> {
        // Sort & dedup. Instruments and assets sort first by the key their lookups binary-search
        // on, `(exchange, name_internal)`, then by every field, so `dedup` still finds exact
        // duplicates side by side. That is the order the derived `Ord`s give, as both lead with
        // those fields; naming the key keeps the lookups correct should a field ever move. The
        // assets' key is `asset_key`; the instruments' is spelled out here because they are not
        // indexed yet, and the `debug_assert!` after indexing checks it agrees with
        // `instrument_key`.
        self.exchanges.sort();
        self.exchanges.dedup();
        self.instruments.sort_by(|a, b| {
            (a.exchange, &a.name_internal)
                .cmp(&(b.exchange, &b.name_internal))
                .then_with(|| a.cmp(b))
        });
        self.instruments.dedup();
        self.assets
            .sort_by(|a, b| asset_key(a).cmp(&asset_key(b)).then_with(|| a.cmp(b)));
        self.assets.dedup();

        // Enforce that every contract multiplier is positive. Applied through
        // `InstrumentKind::contract_size`, so it covers every kind uniformly -- `Spot` reports a
        // hard `Decimal::ONE` and can never trip it, and carving the contract-bearing kinds out
        // individually would take more code than checking them all. See
        // `IndexError::InvalidContractSize` for why neither degenerate value fails downstream.
        for instrument in &self.instruments {
            let contract_size = instrument.kind.contract_size();
            if contract_size <= Decimal::ZERO {
                return Err(IndexError::InvalidContractSize(format!(
                    "{} ({:?}) on {} carries contract_size {contract_size}, but a contract \
                     multiplier must be positive - it scales notional, PnL and fees, so zero \
                     silently zeroes all three and a negative value inverts the sign of PnL",
                    instrument.name_internal,
                    instrument.kind,
                    // `as_str`, not `Display`: the canonical snake_case spelling users write in
                    // configs, rather than the bare variant name.
                    instrument.exchange.as_str(),
                )));
            }
        }

        // Enforce the InstrumentNameInternal uniqueness invariant that index-keyed state assumes.
        // Checked after the dedup above so exact duplicate `Instrument`s -- which are legitimate
        // input, already collapsed to one -- do not trip it.
        let mut names = HashMap::with_capacity(self.instruments.len());
        for instrument in &self.instruments {
            if let Some(previous) = names.insert(&instrument.name_internal, instrument) {
                // The whole `Instrument` is retained, not just its `name_exchange`, because the two
                // colliding instruments frequently share that name: a spot and a CFD on one symbol
                // is the collision this check most plausibly catches, and reporting it as
                // "AAPL and AAPL" asserts they are distinct while printing nothing that
                // distinguishes them. `describe_collision` is what does.
                let [previous, instrument_desc] = describe_collision(previous, instrument);
                return Err(IndexError::DuplicateInstrumentNameInternal(format!(
                    "{} is shared by the distinct instruments {previous} and {instrument_desc} on \
                     {} - every Instrument requires a unique name_internal",
                    instrument.name_internal,
                    // `as_str`, not `Display`: the canonical snake_case spelling users write in
                    // configs, rather than the bare variant name.
                    instrument.exchange.as_str(),
                )));
            }
        }

        // Enforce `(exchange, name_exchange)` uniqueness, ignoring ASCII case: it is the key every
        // venue-sourced order, fill and position is resolved by, and that lookup ignores case (see
        // `try_build`'s rustdoc). Checked after the `name_internal` pass, so a pair reaching it
        // always differs in `name_internal`.
        let mut exchange_names = HashMap::with_capacity(self.instruments.len());
        for instrument in &self.instruments {
            let key = (
                instrument.exchange,
                instrument.name_exchange.name().to_ascii_lowercase_smolstr(),
            );
            if let Some(previous) = exchange_names.insert(key, instrument) {
                let [previous_desc, instrument_desc] = describe_collision(previous, instrument);
                let name = if previous.name_exchange == instrument.name_exchange {
                    instrument.name_exchange.to_string()
                } else {
                    format!(
                        "{} (as {}, the same name ignoring case)",
                        instrument.name_exchange, previous.name_exchange
                    )
                };
                return Err(IndexError::DuplicateInstrumentNameExchange(format!(
                    "{name} on {} is shared by the distinct instruments {previous_desc} and \
                     {instrument_desc} - every Instrument on an exchange requires a name_exchange \
                     unique ignoring ASCII case, since that is the name the exchange reports it by",
                    // `as_str`, not `Display`: the canonical snake_case spelling users write in
                    // configs, rather than the bare variant name.
                    instrument.exchange.as_str(),
                )));
            }
        }

        // Enforce the asset-side twin: `(exchange, name_internal)` must be unique across assets.
        // The dedup above removes only fully equal assets, so two assets differing only in
        // `name_exchange` survive it, and would take two `AssetIndex` slots that lookups keyed on
        // `name_internal` cannot tell apart.
        let mut asset_names = HashMap::with_capacity(self.assets.len());
        for exchange_asset in &self.assets {
            let key = (exchange_asset.exchange, &exchange_asset.asset.name_internal);
            if let Some(previous) = asset_names.insert(key, exchange_asset) {
                return Err(IndexError::DuplicateAssetNameInternal(format!(
                    "{} on {} is shared by the distinct assets with name_exchange {} and {} - \
                     every asset on an exchange requires a unique name_internal",
                    exchange_asset.asset.name_internal,
                    // `as_str`, not `Display`: the canonical snake_case spelling users write in
                    // configs, rather than the bare variant name.
                    exchange_asset.exchange.as_str(),
                    previous.asset.name_exchange,
                    exchange_asset.asset.name_exchange,
                )));
            }
        }

        // Enforce `(exchange, name_exchange)` uniqueness across assets, ignoring ASCII case: it is
        // the key every venue-sourced balance and fee is resolved by. Checked after the
        // `name_internal` pass, so a pair reaching it always differs in `name_internal`.
        let mut asset_exchange_names = HashMap::with_capacity(self.assets.len());
        for exchange_asset in &self.assets {
            let key = (
                exchange_asset.exchange,
                exchange_asset
                    .asset
                    .name_exchange
                    .name()
                    .to_ascii_lowercase_smolstr(),
            );
            if let Some(previous) = asset_exchange_names.insert(key, exchange_asset) {
                return Err(IndexError::DuplicateAssetNameExchange(format!(
                    "{} and {} on {} name the distinct assets with name_internal {} and {} - \
                     every asset on an exchange requires a name_exchange unique ignoring ASCII \
                     case, since that is the name the exchange reports it by",
                    previous.asset.name_exchange,
                    exchange_asset.asset.name_exchange,
                    // `as_str`, not `Display`: the canonical snake_case spelling users write in
                    // configs, rather than the bare variant name.
                    exchange_asset.exchange.as_str(),
                    previous.asset.name_internal,
                    exchange_asset.asset.name_internal,
                )));
            }
        }

        // Index Exchanges
        let exchanges = self
            .exchanges
            .into_iter()
            .enumerate()
            .map(|(index, exchange)| Keyed::new(ExchangeIndex::new(index), exchange))
            .collect::<Vec<_>>();

        // Index Assets
        let assets = self
            .assets
            .into_iter()
            .enumerate()
            .map(|(index, exchange_asset)| Keyed::new(AssetIndex::new(index), exchange_asset))
            .collect::<Vec<_>>();

        // Checked before the instruments below resolve their assets by binary search on this key,
        // which the sort above orders and the uniqueness checks make distinct.
        debug_assert!(
            assets.is_sorted_by(|a, b| asset_key(&a.value) < asset_key(&b.value)),
            "indexed assets are not strictly increasing by (exchange, name_internal)"
        );

        // Index Instruments (also maps any Instrument AssetKeys -> AssetIndex)
        let instruments = self
            .instruments
            .into_iter()
            .enumerate()
            .map(|(index, instrument)| {
                let exchange_id = instrument.exchange;

                // Applied to the execution venue AND to any `DataVenue`, so a data-only venue is
                // indexed on the same terms. Holds because `add_instrument` registers both.
                let instrument = instrument.map_exchange_key(|id| {
                    #[allow(clippy::expect_used)]
                    // Invariant: add_instrument populates exchanges alongside each instrument
                    let exchange_key = find_exchange_by_exchange_id(&exchanges, id)
                        .expect("every exchange related to every instrument has been added");

                    Keyed::new(exchange_key, *id)
                });

                #[allow(clippy::expect_used)]
                // Invariant: add_instrument populates assets alongside each instrument
                let instrument = instrument
                    .map_asset_key_with_lookup(|asset: &Asset| {
                        find_asset_by_exchange_and_name_internal(
                            &assets,
                            exchange_id,
                            &asset.name_internal,
                        )
                    })
                    .expect("every asset related to every instrument has been added");

                Keyed::new(InstrumentIndex::new(index), instrument)
            })
            .collect::<Vec<_>>();

        // The lookups by name binary-search on this key, which the sort above orders and the
        // uniqueness checks make distinct.
        debug_assert!(
            instruments.is_sorted_by(|a, b| instrument_key(a) < instrument_key(b)),
            "indexed instruments are not strictly increasing by (exchange, name_internal)"
        );

        Ok(IndexedInstruments {
            exchanges,
            instruments,
            assets,
        })
    }
}

/// Renders each of two colliding `Instrument`s as its `name_exchange` followed by every field on
/// which it differs from the other, so that a message naming both says which configured entry is
/// which.
///
/// A fixed subset of fields would not do: the full-equality dedup lets through a pair that differs
/// in any one field, so a pair differing only in, say, `underlying` would read "AAPL and AAPL".
fn describe_collision(
    a: &Instrument<ExchangeId, Asset>,
    b: &Instrument<ExchangeId, Asset>,
) -> [String; 2] {
    let describe = |this: &Instrument<ExchangeId, Asset>, other: &Instrument<ExchangeId, Asset>| {
        let mut differences = Vec::new();
        if this.name_internal != other.name_internal {
            differences.push(format!("name_internal {}", this.name_internal));
        }
        if this.exchange != other.exchange {
            // `as_str`, not `Display`: the canonical snake_case spelling users write in configs,
            // rather than the bare variant name.
            differences.push(format!("on {}", this.exchange.as_str()));
        }
        if this.kind != other.kind {
            differences.push(format!("{:?}", this.kind));
        }
        if this.underlying != other.underlying {
            let pair = |underlying: &crate::Underlying<Asset>| {
                format!(
                    "{}/{}",
                    underlying.base.name_internal, underlying.quote.name_internal
                )
            };
            // The internal names are what a config spells, so they are the readable form; only an
            // underlying differing in its assets' exchange-side names alone needs the full dump.
            differences.push(if pair(&this.underlying) != pair(&other.underlying) {
                format!("underlying {}", pair(&this.underlying))
            } else {
                format!("underlying {:?}", this.underlying)
            });
        }
        if this.quote != other.quote {
            differences.push(format!("quote {:?}", this.quote));
        }
        if this.spec != other.spec {
            differences.push(format!("spec {:?}", this.spec));
        }
        if this.data_venue != other.data_venue {
            differences.push(match &this.data_venue {
                Some(data_venue) => format!(
                    "priced on {} as {}",
                    data_venue.exchange.as_str(),
                    this.data_name_exchange(),
                ),
                None => "priced on its own venue".to_owned(),
            });
        }

        if differences.is_empty() {
            this.name_exchange.to_string()
        } else {
            format!("{} ({})", this.name_exchange, differences.join(", "))
        }
    };

    [describe(a, b), describe(b, a)]
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::{
        Underlying,
        instrument::{
            data_venue::DataVenue,
            kind::{InstrumentKind, cfd::CfdContract, perpetual::PerpetualContract},
            name::{InstrumentNameExchange, InstrumentNameInternal},
            quote::InstrumentQuoteAsset,
            spec::{
                InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice, InstrumentSpecQuantity,
            },
        },
        test_utils::{exchange_asset, instrument},
    };
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    #[test]
    fn test_builder_basic_spot() {
        // Add single spot instrument
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
            .build();

        // Verify state
        assert_eq!(indexed.exchanges().len(), 1);
        assert_eq!(indexed.assets().len(), 2); // BTC and USDT
        assert_eq!(indexed.instruments().len(), 1);

        // Verify exchanges indexes
        assert_eq!(indexed.exchanges()[0].value, ExchangeId::BinanceSpot);

        // Verify asset indexes
        assert_eq!(
            indexed.assets()[0].value,
            exchange_asset(ExchangeId::BinanceSpot, "btc"),
        );
        assert_eq!(
            indexed.assets()[1].value,
            exchange_asset(ExchangeId::BinanceSpot, "usdt"),
        );

        // Very instrument indexes
        assert_eq!(
            indexed.instruments()[0].value,
            Instrument {
                exchange: Keyed::new(ExchangeIndex(0), ExchangeId::BinanceSpot),
                data_venue: None,
                name_exchange: InstrumentNameExchange::new("btc_usdt"),
                name_internal: InstrumentNameInternal::new("binance_spot-btc_usdt"),
                underlying: Underlying {
                    base: AssetIndex(0),
                    quote: AssetIndex(1),
                },
                quote: InstrumentQuoteAsset::UnderlyingQuote,
                kind: InstrumentKind::Spot,
                spec: None
            }
        );
    }

    #[test]
    fn add_asset_registers_an_asset_no_instrument_implies() {
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
            .add_asset(exchange_asset(ExchangeId::BinanceSpot, "bnb"))
            .build();

        assert_eq!(indexed.exchanges().len(), 1);
        let assets: Vec<_> = indexed.assets().iter().map(|a| &a.value).collect();
        assert_eq!(
            assets,
            [
                &exchange_asset(ExchangeId::BinanceSpot, "bnb"),
                &exchange_asset(ExchangeId::BinanceSpot, "btc"),
                &exchange_asset(ExchangeId::BinanceSpot, "usdt"),
            ]
        );

        // The instrument's assets still resolve by name after the fee asset sorts before them.
        let underlying = &indexed.instruments()[0].value.underlying;
        assert_eq!(
            indexed.assets()[underlying.base.index()]
                .value
                .asset
                .name_internal
                .as_ref(),
            "btc"
        );
        assert_eq!(
            indexed.assets()[underlying.quote.index()]
                .value
                .asset
                .name_internal
                .as_ref(),
            "usdt"
        );
    }

    #[test]
    fn add_asset_dedups_with_an_instrument_asset_and_registers_its_exchange() {
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
            .add_asset(exchange_asset(ExchangeId::BinanceSpot, "usdt"))
            .add_asset(exchange_asset(ExchangeId::Kraken, "bnb"))
            .build();

        assert_eq!(indexed.assets().len(), 3, "usdt once, plus Kraken's bnb");
        assert!(
            indexed
                .exchanges()
                .iter()
                .any(|exchange| exchange.value == ExchangeId::Kraken),
            "an asset's exchange is registered even with no instrument on it"
        );
    }

    #[test]
    fn add_asset_with_a_conflicting_name_fails_the_build() {
        let with = |asset: Asset| {
            IndexedInstrumentsBuilder::default()
                .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
                .add_asset(ExchangeAsset::new(ExchangeId::BinanceSpot, asset))
                .try_build()
        };

        assert!(matches!(
            with(Asset::new("usdt", "tether")),
            Err(IndexError::DuplicateAssetNameInternal(_))
        ));
        assert!(matches!(
            with(Asset::new("usdt_2", "USDT")),
            Err(IndexError::DuplicateAssetNameExchange(_))
        ));
    }

    #[test]
    fn test_builder_deduplication() {
        // Add same spot instrument twice
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "BTC", "USDT"))
            .add_instrument(instrument(ExchangeId::BinanceSpot, "BTC", "USDT"))
            .build();

        // Should deduplicate exchanges and assets, but not instruments
        assert_eq!(indexed.exchanges().len(), 1); // Exchange are de-duped
        assert_eq!(indexed.assets().len(), 2); // BTC and USDT and de-duped
        assert_eq!(indexed.instruments().len(), 1); // Instruments are de-duped
    }

    #[test]
    fn test_builder_rejects_duplicate_name_internal() {
        // Two genuinely DIFFERENT instruments that share a `name_internal`. The full-equality
        // `Instrument` dedup does not collapse these, so without the guard they would reach
        // `InstrumentStates` as one map entry, silently shifting every later `InstrumentIndex`
        // onto the wrong instrument.
        let shared_name = "binance_spot-btc_usdt";

        let build = |name_exchange| {
            Instrument::new(
                ExchangeId::BinanceSpot,
                shared_name,
                name_exchange,
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new_from_exchange("usdt"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };

        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(build("BTCUSDT"))
            .add_instrument(build("BTC-USDT"))
            .try_build()
            .expect_err("duplicate name_internal must be rejected");

        let IndexError::DuplicateInstrumentNameInternal(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        // The message must name the duplicate and both instruments, or it cannot be acted on.
        assert!(message.contains(shared_name), "{message}");
        assert!(message.contains("BTCUSDT"), "{message}");
        assert!(message.contains("BTC-USDT"), "{message}");
        assert!(message.contains("binance_spot"), "{message}");
    }

    #[test]
    fn test_duplicate_name_internal_message_distinguishes_instruments_sharing_a_name_exchange() {
        // The collision this guard most plausibly catches: a spot and a CFD on one symbol, which is
        // the reason `Cfd` is a distinct kind at all. Both carry the same `name_exchange`, so a
        // message built from names alone reads "AAPL and AAPL on ibkr" -- asserting the two are
        // distinct while printing nothing that says how.
        let shared_name = "ibkr-aapl";

        let build = |kind| {
            Instrument::new(
                ExchangeId::Ibkr,
                shared_name,
                "AAPL",
                Underlying::new(
                    Asset::new_from_exchange("aapl"),
                    Asset::new_from_exchange("usd"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                kind,
                None,
            )
        };

        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(build(InstrumentKind::Spot))
            .add_instrument(build(InstrumentKind::Cfd(CfdContract {
                contract_size: Decimal::ONE,
                settlement_asset: Asset::new_from_exchange("usd"),
            })))
            .try_build()
            .expect_err("duplicate name_internal must be rejected");

        let IndexError::DuplicateInstrumentNameInternal(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        assert!(message.contains(shared_name), "{message}");
        // `kind` is the only field that differs, so it is the only thing that makes the message
        // actionable.
        assert!(message.contains("Spot"), "{message}");
        assert!(message.contains("Cfd"), "{message}");
    }

    #[test]
    fn test_duplicate_name_internal_message_distinguishes_instruments_sharing_everything_but_a_data_venue()
     {
        // The other axis a colliding pair can differ on while sharing `name_exchange` AND `kind`:
        // one symbol configured twice, priced on a different venue each time. `data_venue` is part
        // of `Instrument`s equality, so the dedup does not collapse these either -- and a message
        // built from `name_exchange` and `kind` alone would read "AAPL (Spot) and AAPL (Spot)".
        let shared_name = "ibkr-aapl";

        let build = |data_venue| {
            Instrument::new(
                ExchangeId::Ibkr,
                shared_name,
                "AAPL",
                Underlying::new(
                    Asset::new_from_exchange("aapl"),
                    Asset::new_from_exchange("usd"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
            .with_data_venue(DataVenue::new_same_name(data_venue))
        };

        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(build(ExchangeId::LseEquities))
            .add_instrument(build(ExchangeId::BinanceSpot))
            .try_build()
            .expect_err("duplicate name_internal must be rejected");

        let IndexError::DuplicateInstrumentNameInternal(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        assert!(message.contains(shared_name), "{message}");
        // The data venue is the only field that differs, so naming both is the only thing that
        // tells the operator which of the two configured entries to change.
        assert!(message.contains("lse_equities"), "{message}");
        assert!(message.contains("binance_spot"), "{message}");
    }

    #[test]
    fn test_duplicate_name_internal_message_distinguishes_instruments_differing_only_in_underlying()
    {
        // Neither `kind` nor `data_venue` differs here, so a message built from those alone would
        // read "BTCUSD (Spot) and BTCUSD (Spot)". The underlying is the field that tells them apart.
        let build = |quote| {
            Instrument::new(
                ExchangeId::BinanceSpot,
                "binance_spot-btc_usd",
                "BTCUSD",
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new_from_exchange(quote),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };

        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(build("usdt"))
            .add_instrument(build("usdc"))
            .try_build()
            .expect_err("duplicate name_internal must be rejected");

        let IndexError::DuplicateInstrumentNameInternal(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        assert!(message.contains("underlying btc/usdt"), "{message}");
        assert!(message.contains("underlying btc/usdc"), "{message}");
    }

    #[test]
    fn test_duplicate_name_internal_message_distinguishes_underlyings_differing_only_in_an_exchange_name()
     {
        // Both underlyings read `btc/usdt` by internal name, so only the assets' exchange-side
        // names tell them apart, and the message must reach for them.
        let build = |quote_name_exchange| {
            Instrument::new(
                ExchangeId::BinanceSpot,
                "binance_spot-btc_usdt",
                "BTCUSDT",
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new("usdt", quote_name_exchange),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };

        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(build("USDT"))
            .add_instrument(build("USDT-ERC20"))
            .try_build()
            .expect_err("duplicate name_internal must be rejected");

        let IndexError::DuplicateInstrumentNameInternal(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        assert!(message.contains("\"USDT\""), "{message}");
        assert!(message.contains("USDT-ERC20"), "{message}");
    }

    /// A spot and a CFD named `AAPL` on one venue, with distinct internal names: the
    /// `name_internal` check passes them, but every fill the venue reports for `AAPL` could resolve
    /// to either.
    fn aapl_on_ibkr(
        name_internal: &str,
        kind: InstrumentKind<Asset>,
    ) -> Instrument<ExchangeId, Asset> {
        Instrument::new(
            ExchangeId::Ibkr,
            name_internal,
            "AAPL",
            Underlying::new(
                Asset::new_from_exchange("aapl"),
                Asset::new_from_exchange("usd"),
            ),
            InstrumentQuoteAsset::UnderlyingQuote,
            kind,
            None,
        )
    }

    fn aapl_cfd() -> InstrumentKind<Asset> {
        InstrumentKind::Cfd(CfdContract {
            contract_size: Decimal::ONE,
            settlement_asset: Asset::new_from_exchange("usd"),
        })
    }

    #[test]
    fn two_instruments_sharing_a_name_exchange_on_one_exchange_are_rejected() {
        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(aapl_on_ibkr("ibkr-aapl", InstrumentKind::Spot))
            .add_instrument(aapl_on_ibkr("ibkr-aapl-cfd", aapl_cfd()))
            .try_build()
            .expect_err("a duplicate (exchange, name_exchange) must be rejected");

        let IndexError::DuplicateInstrumentNameExchange(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        // The shared name, the exchange, and what tells the two entries apart.
        assert!(message.contains("AAPL on ibkr"), "{message}");
        assert!(message.contains("name_internal ibkr-aapl,"), "{message}");
        assert!(message.contains("ibkr-aapl-cfd"), "{message}");
        assert!(message.contains("Spot"), "{message}");
        assert!(message.contains("Cfd"), "{message}");
    }

    #[test]
    fn one_name_exchange_on_two_exchanges_is_not_a_collision() {
        let on_alpaca = Instrument::new(
            ExchangeId::AlpacaBroker,
            "alpaca-aapl",
            "AAPL",
            Underlying::new(
                Asset::new_from_exchange("aapl"),
                Asset::new_from_exchange("usd"),
            ),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        );

        let instruments = IndexedInstrumentsBuilder::default()
            .add_instrument(aapl_on_ibkr("ibkr-aapl", InstrumentKind::Spot))
            .add_instrument(on_alpaca)
            .try_build()
            .expect("the same symbol on two exchanges must build");

        assert_eq!(instruments.instruments().len(), 2);
    }

    #[test]
    fn try_new_rejects_a_duplicate_name_exchange_too() {
        let result = IndexedInstruments::try_new([
            aapl_on_ibkr("ibkr-aapl", InstrumentKind::Spot),
            aapl_on_ibkr("ibkr-aapl-cfd", aapl_cfd()),
        ]);

        assert!(
            matches!(result, Err(IndexError::DuplicateInstrumentNameExchange(_))),
            "{result:?}"
        );
    }

    /// One exchange spelling a quote asset two ways, both normalising to `usdt`.
    fn spot_quoted_in(base: &str, quote_name_exchange: &str) -> Instrument<ExchangeId, Asset> {
        Instrument::spot(
            ExchangeId::BinanceSpot,
            format!("binance_spot-{base}_usdt"),
            format!("{}USDT", base.to_uppercase()),
            Underlying::new(
                Asset::new_from_exchange(base),
                Asset::new("usdt", quote_name_exchange),
            ),
            None,
        )
    }

    #[test]
    fn two_assets_sharing_a_name_internal_on_one_exchange_are_rejected() {
        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(spot_quoted_in("btc", "USDT"))
            .add_instrument(spot_quoted_in("eth", "usdt.e"))
            .try_build()
            .expect_err("an (exchange, name_internal) asset collision must be rejected");

        let IndexError::DuplicateAssetNameInternal(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };
        assert!(message.contains("usdt on binance_spot"), "{message}");
        // Both spellings are named: they are the only thing telling the operator what collided.
        assert!(message.contains("USDT"), "{message}");
        assert!(message.contains("usdt.e"), "{message}");
    }

    // Distinct instruments, or assets, sharing a key are named in one order whichever was added
    // first: the build sorts by every field after the key, so the same configuration always
    // reports the same collision.
    #[test]
    fn a_name_collision_is_reported_the_same_whatever_the_order_added() {
        let report = |first, second| {
            format!(
                "{:?}",
                IndexedInstrumentsBuilder::default()
                    .add_instrument(first)
                    .add_instrument(second)
                    .try_build()
                    .expect_err("a collision must be rejected")
            )
        };

        let btc_usdt = |name_exchange: &str| {
            Instrument::spot(
                ExchangeId::BinanceSpot,
                "binance_spot-btc_usdt",
                name_exchange,
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new_from_exchange("usdt"),
                ),
                None,
            )
        };
        assert_eq!(
            report(btc_usdt("BTCUSDT"), btc_usdt("BTC-USDT")),
            report(btc_usdt("BTC-USDT"), btc_usdt("BTCUSDT"))
        );

        assert_eq!(
            report(
                spot_quoted_in("btc", "USDT"),
                spot_quoted_in("eth", "usdt.e")
            ),
            report(
                spot_quoted_in("eth", "usdt.e"),
                spot_quoted_in("btc", "USDT")
            )
        );
    }

    #[test]
    fn two_instruments_whose_name_exchange_differs_only_in_case_are_rejected() {
        let mut lower = aapl_on_ibkr("ibkr-aapl-cfd", aapl_cfd());
        lower.name_exchange = InstrumentNameExchange::new("aapl");

        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(aapl_on_ibkr("ibkr-aapl", InstrumentKind::Spot))
            .add_instrument(lower)
            .try_build()
            .expect_err("names that differ only in case are one name to the lookup");

        let IndexError::DuplicateInstrumentNameExchange(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };
        // Both spellings are named, and the message says why they collide.
        assert!(message.contains("AAPL"), "{message}");
        assert!(message.contains("aapl"), "{message}");
        assert!(message.contains("ignoring case"), "{message}");
    }

    #[test]
    fn two_assets_whose_name_exchange_differs_only_in_case_are_rejected() {
        let error = IndexedInstrumentsBuilder::default()
            .add_instrument(spot_quoted_in("btc", "USDT"))
            .add_instrument(Instrument::spot(
                ExchangeId::BinanceSpot,
                "binance_spot-eth_tether",
                "ETHTETHER",
                Underlying::new(
                    Asset::new_from_exchange("eth"),
                    Asset::new("tether", "usdt"),
                ),
                None,
            ))
            .try_build()
            .expect_err("an (exchange, name_exchange) asset collision must be rejected");

        let IndexError::DuplicateAssetNameExchange(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };
        assert!(message.contains("USDT"), "{message}");
        assert!(message.contains("usdt"), "{message}");
        assert!(message.contains("tether"), "{message}");
        assert!(message.contains("binance_spot"), "{message}");
    }

    #[test]
    fn two_assets_sharing_a_name_exchange_exactly_are_rejected() {
        // Before the name_exchange check, this pair built: two AssetIndex slots under one venue
        // name, of which the execution lookup could resolve only one.
        let result = IndexedInstruments::try_new([
            spot_quoted_in("btc", "USDT"),
            Instrument::spot(
                ExchangeId::BinanceSpot,
                "binance_spot-eth_tether",
                "ETHUSDT",
                Underlying::new(
                    Asset::new_from_exchange("eth"),
                    Asset::new("tether", "USDT"),
                ),
                None,
            ),
        ]);

        assert!(
            matches!(result, Err(IndexError::DuplicateAssetNameExchange(_))),
            "{result:?}"
        );
    }

    #[test]
    fn one_asset_name_internal_on_two_exchanges_is_not_a_collision() {
        let mut coinbase = spot_quoted_in("eth", "usdt.e");
        coinbase.exchange = ExchangeId::Coinbase;

        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(spot_quoted_in("btc", "USDT"))
            .add_instrument(coinbase)
            .try_build()
            .expect("an asset name is unique per exchange, not across exchanges");

        assert_eq!(indexed.assets().len(), 4);
    }

    /// Builds a one-instrument collection whose only variable is the CFD multiplier.
    fn cfd_with_contract_size(contract_size: Decimal) -> Result<IndexedInstruments, IndexError> {
        IndexedInstrumentsBuilder::default()
            .add_instrument(Instrument::new(
                ExchangeId::Ibkr,
                "ibkr-spx500_usd",
                "SPX500",
                Underlying::new(
                    Asset::new_from_exchange("spx500"),
                    Asset::new_from_exchange("usd"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Cfd(CfdContract {
                    contract_size,
                    settlement_asset: Asset::new_from_exchange("usd"),
                }),
                None,
            ))
            .try_build()
    }

    #[test]
    fn a_zero_contract_size_is_rejected_rather_than_silently_zeroing_notional_pnl_and_fees() {
        // Zero is the dangerous value precisely because nothing downstream fails on it: every
        // notional, fee and PnL becomes zero, so the run completes and reads as a strategy that
        // found no edge.
        let error = cfd_with_contract_size(Decimal::ZERO)
            .expect_err("a zero contract multiplier must be rejected");

        let IndexError::InvalidContractSize(message) = &error else {
            panic!("unexpected error variant: {error:?}")
        };

        // The message must identify which instrument carried it, or an operator with a hundred
        // configured instruments cannot act on it.
        assert!(message.contains("ibkr-spx500_usd"), "{message}");
        assert!(message.contains("ibkr"), "{message}");
    }

    #[test]
    fn a_negative_contract_size_is_rejected_rather_than_inverting_the_sign_of_pnl() {
        let error = cfd_with_contract_size(dec!(-25))
            .expect_err("a negative contract multiplier must be rejected");

        assert!(
            matches!(error, IndexError::InvalidContractSize(_)),
            "unexpected error variant: {error:?}"
        );
    }

    #[test]
    fn a_positive_contract_size_builds() {
        // The control: the guard must reject only the degenerate values. €25-per-point is an
        // ordinary index CFD multiplier, not an edge case.
        let indexed = cfd_with_contract_size(dec!(25)).expect("a positive multiplier is valid");

        assert_eq!(indexed.instruments().len(), 1);
        assert_eq!(
            indexed.instruments()[0].value.kind.contract_size(),
            dec!(25)
        );
    }

    #[test]
    fn the_contract_size_guard_covers_every_kind_that_carries_one() {
        // The check reads `InstrumentKind::contract_size`, so it is uniform by construction -- but
        // that is the property worth pinning, since a future kind gaining a multiplier inherits
        // the guard for free only as long as it reports through that accessor.
        let usd = || Asset::new_from_exchange("usd");

        let kinds = [
            InstrumentKind::Perpetual(PerpetualContract {
                contract_size: Decimal::ZERO,
                settlement_asset: usd(),
            }),
            InstrumentKind::Cfd(CfdContract {
                contract_size: Decimal::ZERO,
                settlement_asset: usd(),
            }),
        ];

        for kind in kinds {
            let error = IndexedInstrumentsBuilder::default()
                .add_instrument(Instrument::new(
                    ExchangeId::Ibkr,
                    "ibkr-aapl",
                    "AAPL",
                    Underlying::new(Asset::new_from_exchange("aapl"), usd()),
                    InstrumentQuoteAsset::UnderlyingQuote,
                    kind.clone(),
                    None,
                ))
                .try_build()
                .expect_err("a zero contract multiplier must be rejected on every kind");

            assert!(
                matches!(error, IndexError::InvalidContractSize(_)),
                "{kind:?} was not guarded: {error:?}"
            );
        }

        // `Spot` reports a hard `Decimal::ONE` and therefore cannot trip the guard -- pinned so a
        // future change to that accessor cannot make every spot collection unbuildable.
        assert!(
            IndexedInstrumentsBuilder::default()
                .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
                .try_build()
                .is_ok()
        );
    }

    #[test]
    fn try_new_applies_the_same_collection_invariants_as_the_builder() {
        // `IndexedInstruments::try_new` is the entry point config-derived collections actually
        // take, and it folds into the builder -- but nothing pinned that, so a future
        // reimplementation could bypass `try_build` and lose both guards silently.
        let duplicate = |name_exchange| {
            Instrument::new(
                ExchangeId::BinanceSpot,
                "binance_spot-btc_usdt",
                name_exchange,
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new_from_exchange("usdt"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };

        assert!(matches!(
            IndexedInstruments::try_new([duplicate("BTCUSDT"), duplicate("BTC-USDT")]),
            Err(IndexError::DuplicateInstrumentNameInternal(_))
        ));

        assert!(matches!(
            IndexedInstruments::try_new([Instrument::new(
                ExchangeId::Ibkr,
                "ibkr-spx500_usd",
                "SPX500",
                Underlying::new(
                    Asset::new_from_exchange("spx500"),
                    Asset::new_from_exchange("usd"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Cfd(CfdContract {
                    contract_size: Decimal::ZERO,
                    settlement_asset: Asset::new_from_exchange("usd"),
                }),
                None,
            )]),
            Err(IndexError::InvalidContractSize(_))
        ));

        // And the valid case still builds, so the assertions above are not passing on a
        // constructor that rejects everything.
        let indexed = IndexedInstruments::try_new([
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::BinanceSpot, "eth", "usdt"),
        ])
        .expect("two distinct spot instruments are a valid collection");

        assert_eq!(indexed.instruments().len(), 2);
        assert_eq!(indexed.exchanges().len(), 1);
        // BTC, ETH, USDT -- the shared quote is indexed once.
        assert_eq!(indexed.assets().len(), 3);
    }

    #[test]
    #[should_panic(expected = "invalid contract_size")]
    fn new_panics_on_an_invalid_collection_rather_than_indexing_it() {
        // The infallible convenience must not be a way around the guard.
        let _ = IndexedInstruments::new([Instrument::new(
            ExchangeId::Ibkr,
            "ibkr-spx500_usd",
            "SPX500",
            Underlying::new(
                Asset::new_from_exchange("spx500"),
                Asset::new_from_exchange("usd"),
            ),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Cfd(CfdContract {
                contract_size: Decimal::ZERO,
                settlement_asset: Asset::new_from_exchange("usd"),
            }),
            None,
        )]);
    }

    #[test]
    #[should_panic(expected = "duplicate InstrumentNameInternal")]
    fn test_builder_build_panics_on_duplicate_name_internal() {
        let build = |name_exchange| {
            Instrument::new(
                ExchangeId::BinanceSpot,
                "binance_spot-btc_usdt",
                name_exchange,
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new_from_exchange("usdt"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        };

        let _ = IndexedInstrumentsBuilder::default()
            .add_instrument(build("BTCUSDT"))
            .add_instrument(build("BTC-USDT"))
            .build();
    }

    #[test]
    fn test_builder_exact_duplicate_instruments_are_not_a_name_collision() {
        // The same instrument added twice is legitimate input -- the pre-existing dedup collapses
        // it to one -- so the uniqueness guard must not fire. Pins the guard's position after the
        // dedup rather than before it.
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
            .add_instrument(instrument(ExchangeId::BinanceSpot, "btc", "usdt"))
            .try_build()
            .expect("exact duplicates are deduped, not a name collision");

        assert_eq!(indexed.instruments().len(), 1);
    }

    /// An `AAPL` executed on Alpaca but priced by LSE — the same-kind data-venue substitution the
    /// field exists for.
    fn dual_venue_instrument() -> Instrument<ExchangeId, Asset> {
        Instrument::spot(
            ExchangeId::AlpacaBroker,
            "alpaca_broker-aapl",
            "AAPL",
            Underlying::new(
                Asset::new_from_exchange("aapl"),
                Asset::new_from_exchange("usd"),
            ),
            None,
        )
        .with_data_venue(DataVenue::new_same_name(ExchangeId::LseEquities))
    }

    #[test]
    fn a_data_only_venue_is_indexed_so_it_can_carry_connectivity_state() {
        // The registration that makes a data-only venue expressible at all: it appears on no
        // instrument's `exchange`, so without this it would have no `ExchangeIndex` and no
        // `ConnectivityState`, and its first market event would hit a missing-exchange lookup.
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(dual_venue_instrument())
            .try_build()
            .expect("a dual-venue instrument is a valid collection");

        let exchanges = indexed
            .exchanges()
            .iter()
            .map(|keyed| keyed.value)
            .collect::<Vec<_>>();

        assert!(
            exchanges.contains(&ExchangeId::AlpacaBroker),
            "{exchanges:?}"
        );
        assert!(
            exchanges.contains(&ExchangeId::LseEquities),
            "{exchanges:?}"
        );
    }

    #[test]
    fn a_data_only_venue_contributes_no_assets() {
        // A data-only venue holds no balances, and `ExchangeAsset` keys balance state. Registering
        // its assets would seed balances for an account that does not exist, and double the asset
        // index space for every dual-venue instrument.
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(dual_venue_instrument())
            .try_build()
            .expect("a dual-venue instrument is a valid collection");

        // AAPL and USD, on the execution venue only.
        assert_eq!(indexed.assets().len(), 2);
        assert!(
            indexed
                .assets()
                .iter()
                .all(|keyed| keyed.value.exchange == ExchangeId::AlpacaBroker),
            "{:?}",
            indexed.assets()
        );
    }

    #[test]
    fn a_dual_venue_instrument_carries_the_data_venues_own_exchange_index() {
        // The indexing must resolve the data venue against the data venue -- stamping the
        // execution venue's key onto it would point market-data state at the wrong exchange, with
        // nothing at runtime to signal it.
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(dual_venue_instrument())
            .try_build()
            .expect("a dual-venue instrument is a valid collection");

        let instrument = &indexed.instruments()[0].value;

        let data_venue = instrument
            .data_venue
            .as_ref()
            .expect("the data venue survives indexing");

        assert_eq!(data_venue.exchange.value, ExchangeId::LseEquities);
        assert_ne!(data_venue.exchange.key, instrument.exchange.key);

        // And the key is the one the exchange index actually assigned to LSE.
        let expected = indexed
            .exchanges()
            .iter()
            .find(|keyed| keyed.value == ExchangeId::LseEquities)
            .expect("LSE is indexed")
            .key;
        assert_eq!(data_venue.exchange.key, expected);
    }

    #[test]
    fn a_data_venue_pointing_at_the_execution_venue_does_not_duplicate_the_exchange() {
        // Degenerate but legal: stating the data venue explicitly when it is the same venue. The
        // exchange dedup must absorb it, or the venue would be indexed twice and every later
        // ExchangeIndex would shift.
        let builder = IndexedInstrumentsBuilder::default().add_instrument(
            instrument(ExchangeId::BinanceSpot, "btc", "usdt")
                .with_data_venue(DataVenue::new_same_name(ExchangeId::BinanceSpot)),
        );

        // Asserted before the build, because the post-build count alone would also hold if
        // `add_instrument` never registered the data venue at all -- which is the bug this test
        // must not pass through. The registration is unconditional; the dedup is what makes the
        // degenerate case harmless.
        assert_eq!(
            builder.exchanges,
            vec![ExchangeId::BinanceSpot; 2],
            "the data venue is registered unconditionally, whatever venue it names",
        );

        let indexed = builder
            .try_build()
            .expect("a self-referential data venue is valid, if redundant");

        assert_eq!(indexed.exchanges().len(), 1);
    }

    #[test]
    fn test_builder_multiple_exchanges() {
        // Add instruments from different exchanges
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "BTC", "USDT"))
            .add_instrument(instrument(ExchangeId::Coinbase, "BTC", "USD"))
            .build();

        // Should maintain separate indices for same asset on different exchanges
        assert_eq!(indexed.exchanges().len(), 2);
        assert_eq!(indexed.assets().len(), 4); // BTC on both exchanges, USDT and USD
        assert_eq!(indexed.instruments().len(), 2);
    }

    #[test]
    fn test_builder_asset_unit_handling() {
        // Create instrument with asset-based order quantity
        let base_asset = Asset::new_from_exchange("BTC");
        let quote_asset = Asset::new_from_exchange("USDT");

        let instrument = Instrument::new(
            ExchangeId::BinanceSpot,
            "binance_spot_btc_usdt",
            "BTC-USDT",
            Underlying::new(base_asset.clone(), quote_asset.clone()),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            Some(InstrumentSpec {
                price: InstrumentSpecPrice {
                    min: dec!(0.1),
                    tick_size: dec!(0.1),
                },
                quantity: InstrumentSpecQuantity {
                    unit: OrderQuantityUnits::Asset(base_asset.clone()),
                    min: dec!(0.001),
                    increment: dec!(0.001),
                },
                notional: InstrumentSpecNotional { min: dec!(10) },
            }),
        );

        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument)
            .build();

        // Should index the asset used in OrderQuantityUnits
        assert_eq!(indexed.assets().len(), 2);
        assert_eq!(
            indexed.assets()[0].value,
            exchange_asset(ExchangeId::BinanceSpot, "BTC")
        );
    }

    /// `Base` names no asset, so it registers none and stays `Base` once indexed.
    #[test]
    fn a_spec_in_base_registers_no_asset_of_its_own() {
        let mut instrument = instrument(ExchangeId::BinanceSpot, "BTC", "USDT");
        instrument.spec = Some(InstrumentSpec::new(
            InstrumentSpecPrice::new(dec!(0.1), dec!(0.1)),
            InstrumentSpecQuantity::new(OrderQuantityUnits::Base, dec!(0.001), dec!(0.001)),
            InstrumentSpecNotional::new(dec!(10)),
        ));

        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument)
            .build();

        assert_eq!(indexed.assets().len(), 2);
        let spec = indexed.instruments()[0].value.spec.as_ref().unwrap();
        assert_eq!(spec.quantity.unit, OrderQuantityUnits::Base);
    }

    #[test]
    fn test_builder_ordering() {
        // Add instruments in any order
        let indexed = IndexedInstrumentsBuilder::default()
            .add_instrument(instrument(ExchangeId::BinanceSpot, "BTC", "USDT"))
            .add_instrument(instrument(ExchangeId::Coinbase, "ETH", "USD"))
            .build();

        // Verify exchanges are ordered by input sequence
        assert_eq!(indexed.exchanges()[0].value, ExchangeId::BinanceSpot);
        assert_eq!(indexed.exchanges()[1].value, ExchangeId::Coinbase);

        // Verify exchanges are ordered by input sequence
        assert_eq!(
            indexed.assets()[0].value,
            exchange_asset(ExchangeId::BinanceSpot, "BTC")
        );
        assert_eq!(
            indexed.assets()[1].value,
            exchange_asset(ExchangeId::BinanceSpot, "USDT")
        );
        assert_eq!(
            indexed.assets()[2].value,
            exchange_asset(ExchangeId::Coinbase, "ETH")
        );
        assert_eq!(
            indexed.assets()[3].value,
            exchange_asset(ExchangeId::Coinbase, "USD")
        );

        // Verify instruments are ordered by input sequence
        assert_eq!(
            indexed.instruments()[0].value,
            Instrument {
                exchange: Keyed::new(ExchangeIndex(0), ExchangeId::BinanceSpot),
                data_venue: None,
                name_exchange: InstrumentNameExchange::new("BTC_USDT"),
                name_internal: InstrumentNameInternal::new("binance_spot-btc_usdt"),
                underlying: Underlying {
                    base: AssetIndex(0),
                    quote: AssetIndex(1),
                },
                quote: InstrumentQuoteAsset::UnderlyingQuote,
                kind: InstrumentKind::Spot,
                spec: None
            }
        );

        assert_eq!(
            indexed.instruments()[1].value,
            Instrument {
                exchange: Keyed::new(ExchangeIndex(1), ExchangeId::Coinbase),
                data_venue: None,
                name_exchange: InstrumentNameExchange::new("ETH_USD"),
                name_internal: InstrumentNameInternal::new("coinbase-eth_usd"),
                underlying: Underlying {
                    base: AssetIndex(2),
                    quote: AssetIndex(3),
                },
                quote: InstrumentQuoteAsset::UnderlyingQuote,
                kind: InstrumentKind::Spot,
                spec: None
            }
        );
    }
}
