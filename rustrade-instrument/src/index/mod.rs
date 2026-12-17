use crate::{
    Keyed,
    asset::{Asset, AssetIndex, ExchangeAsset, name::AssetNameInternal},
    exchange::{ExchangeId, ExchangeIndex},
    index::{builder::IndexedInstrumentsBuilder, error::IndexError},
    instrument::{Instrument, InstrumentIndex, name::InstrumentNameInternal},
};
use serde::{Deserialize, Serialize, Serializer, ser::SerializeSeq};

pub mod builder;

/// Contains error variants that can occur when working with an [`IndexedInstruments`] collection.
pub mod error;

/// Indexed collection of exchanges, assets, and instruments.
///
/// Initialise incrementally via the [`IndexedInstrumentsBuilder`], or all at once via the
/// constructor.
///
/// The indexed collection is useful for creating efficient O(1) constant lookup state management
/// systems where the state is keyed on an instrument, asset, or exchange.
///
/// For example uses cases, see the central `rustrade` crate `EngineState` design.
///
/// # Index Relationships
/// - `ExchangeIndex`: Unique index for each [`ExchangeId`] added during initialisation.
/// - `InstrumentIndex`: Unique identifier for each [`Instrument`] added during initialisation.
/// - `AssetIndex`: Unique identifier for each [`ExchangeAsset`] added during initialisation.
///
/// # Lookups
/// Every lookup by index ([`Self::find_exchange`], [`Self::find_asset`], [`Self::find_instrument`])
/// reads the index's position, in O(1): indices are assigned in order as the collection is built.
/// The lookups by name ([`Self::find_instrument_index`], [`Self::find_asset_index`]) binary-search,
/// in O(log n): instruments and assets are each sorted by `(exchange, name_internal)`, which the
/// build makes unique. [`Self::find_exchange_index`] scans the few exchanges.
///
/// # Serialisation
/// Serialises as the plain list of unindexed `Instrument<ExchangeId, Asset>`s it indexes, and
/// deserialises from that list through [`Self::try_new`]. No index is ever read from a payload,
/// so a deserialised collection upholds every invariant a built one does, and a payload that
/// breaks one fails with the same [`IndexError`] `try_new` returns. Building sorts and
/// de-duplicates, and every asset is derived from the instruments and unique by exchange and
/// [`AssetNameInternal`], so a round trip reproduces the same indices.
#[derive(Debug, Clone, PartialEq, PartialOrd, Deserialize)]
#[serde(try_from = "Vec<Instrument<ExchangeId, Asset>>")]
pub struct IndexedInstruments {
    exchanges: Vec<Keyed<ExchangeIndex, ExchangeId>>,
    assets: Vec<Keyed<AssetIndex, ExchangeAsset<Asset>>>,
    instruments:
        Vec<Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>>,
}

impl IndexedInstruments {
    /// Initialises a new `IndexedInstruments` from an iterator of [`Instrument`]s.
    ///
    /// This method indexes all unique exchanges, assets, and instruments, creating efficient
    /// lookup tables for each entity type.
    ///
    /// Note that once an `IndexedInstruments` has been constructed, it cannot be mutated (this
    /// could invalidate existing index lookup tables).
    ///
    /// For incremental initialisation, see the [`IndexedInstrumentsBuilder`].
    ///
    /// # Panics
    /// Panics if the provided `Instrument`s are not a valid collection — see [`Self::try_new`],
    /// which returns that as an [`IndexError`] instead.
    pub fn new<Iter, I>(instruments: Iter) -> Self
    where
        Iter: IntoIterator<Item = I>,
        I: Into<Instrument<ExchangeId, Asset>>,
    {
        // Deliberate panic: `new` is the infallible convenience over `try_new`, and mirrors
        // `IndexedInstrumentsBuilder::build`. `FromIterator` cannot return a `Result`, so an
        // infallible constructor has to exist regardless.
        #[allow(clippy::panic)] // Documented in this method's `# Panics` section.
        Self::try_new(instruments)
            .unwrap_or_else(|error| panic!("failed to build IndexedInstruments: {error}"))
    }

    /// Initialises a new `IndexedInstruments` from an iterator of [`Instrument`]s, returning an
    /// [`IndexError`] if they are not a valid collection.
    ///
    /// # Errors
    /// Returns [`IndexError::DuplicateInstrumentNameInternal`] if two `Instrument`s share an
    /// [`InstrumentNameInternal`], [`IndexError::DuplicateInstrumentNameExchange`] if two on one
    /// exchange share an [`InstrumentNameExchange`](crate::instrument::name::InstrumentNameExchange),
    /// [`IndexError::DuplicateAssetNameInternal`] if two distinct assets on one exchange share an
    /// [`AssetNameInternal`], or [`IndexError::InvalidContractSize`] if an `Instrument` carries a
    /// non-positive `contract_size` — see [`IndexedInstrumentsBuilder::try_build`] for why each
    /// invariant exists.
    pub fn try_new<Iter, I>(instruments: Iter) -> Result<Self, IndexError>
    where
        Iter: IntoIterator<Item = I>,
        I: Into<Instrument<ExchangeId, Asset>>,
    {
        instruments
            .into_iter()
            .fold(Self::builder(), |builder, instrument| {
                builder.add_instrument(instrument.into())
            })
            .try_build()
    }

    /// Returns a new [`IndexedInstrumentsBuilder`] useful for incremental initialisation of
    /// `IndexedInstruments`.
    pub fn builder() -> IndexedInstrumentsBuilder {
        IndexedInstrumentsBuilder::default()
    }

    /// Returns a reference to the [`ExchangeIndex`] <--> [`ExchangeId`] associations.
    pub fn exchanges(&self) -> &[Keyed<ExchangeIndex, ExchangeId>] {
        &self.exchanges
    }

    /// Returns a reference to the [`AssetIndex`] <--> [`ExchangeAsset`] associations.
    pub fn assets(&self) -> &[Keyed<AssetIndex, ExchangeAsset<Asset>>] {
        &self.assets
    }

    /// Returns a reference to the [`InstrumentIndex`] <--> [`Instrument`] associations.
    pub fn instruments(
        &self,
    ) -> &[Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>] {
        &self.instruments
    }

    /// Finds the [`ExchangeIndex`] of `exchange`, scanning the collection's exchanges, which are
    /// few.
    ///
    /// # Errors
    /// Returns [`IndexError::ExchangeIndex`] if this collection holds no such exchange. Its
    /// message lists at most the first 20 exchanges, then how many more there are.
    pub fn find_exchange_index(&self, exchange: ExchangeId) -> Result<ExchangeIndex, IndexError> {
        find_exchange_by_exchange_id(&self.exchanges, &exchange)
    }

    /// Finds the [`ExchangeId`] at `index`, in O(1).
    ///
    /// # Errors
    /// Returns [`IndexError::ExchangeIndex`] if this collection holds no exchange at `index`.
    pub fn find_exchange(&self, index: ExchangeIndex) -> Result<ExchangeId, IndexError> {
        self.exchanges
            .get(index.index())
            .filter(|keyed| keyed.key == index)
            .map(|keyed| keyed.value)
            .ok_or_else(|| {
                IndexError::ExchangeIndex(format!(
                    "ExchangeIndex: {index} is not present in indexed instrument exchanges"
                ))
            })
    }

    /// Finds the [`AssetIndex`] of the asset `name` (eg/ "btc", "usdt") on `exchange`, by binary
    /// search, in O(log n).
    ///
    /// # Errors
    /// Returns [`IndexError::AssetIndex`] if this collection holds no such asset. Its message
    /// lists at most the first 20 assets, then how many more there are.
    pub fn find_asset_index(
        &self,
        exchange: ExchangeId,
        name: &AssetNameInternal,
    ) -> Result<AssetIndex, IndexError> {
        find_asset_by_exchange_and_name_internal(&self.assets, exchange, name)
    }

    /// Finds the [`ExchangeAsset`] at `index`, in O(1).
    ///
    /// # Errors
    /// Returns [`IndexError::AssetIndex`] if this collection holds no asset at `index`.
    pub fn find_asset(&self, index: AssetIndex) -> Result<&ExchangeAsset<Asset>, IndexError> {
        self.assets
            .get(index.index())
            .filter(|keyed| keyed.key == index)
            .map(|keyed| &keyed.value)
            .ok_or_else(|| {
                IndexError::AssetIndex(format!(
                    "AssetIndex: {index} is not present in indexed instrument assets"
                ))
            })
    }

    /// Finds the [`InstrumentIndex`] of the instrument `name` (eg/ `binance_spot-btc_usdt`) on
    /// `exchange`, its execution venue, by binary search, in O(log n).
    ///
    /// # Errors
    /// Returns [`IndexError::InstrumentIndex`] if this collection holds no such instrument. Its
    /// message lists at most the first 20 instruments, then how many more there are.
    pub fn find_instrument_index(
        &self,
        exchange: ExchangeId,
        name: &InstrumentNameInternal,
    ) -> Result<InstrumentIndex, IndexError> {
        self.instruments
            .binary_search_by(|keyed| instrument_key(keyed).cmp(&(exchange, name)))
            .ok()
            .and_then(|position| self.instruments.get(position))
            .map(|keyed| keyed.key)
            .ok_or_else(|| {
                IndexError::InstrumentIndex(format!(
                    "Instrument: ({exchange}, {name}) is not present in indexed instruments: {}",
                    list_for_miss(self.instruments.iter().map(|keyed| format!(
                        "({}, {})",
                        keyed.value.exchange.value, keyed.value.name_internal
                    )))
                ))
            })
    }

    /// Finds the [`Instrument`] at `index`, in O(1).
    ///
    /// # Errors
    /// Returns [`IndexError::InstrumentIndex`] if this collection holds no instrument at `index`.
    pub fn find_instrument(
        &self,
        index: InstrumentIndex,
    ) -> Result<&Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>, IndexError> {
        self.instruments
            .get(index.index())
            .filter(|keyed| keyed.key == index)
            .map(|keyed| &keyed.value)
            .ok_or_else(|| {
                IndexError::InstrumentIndex(format!(
                    "InstrumentIndex: {index} is not present in indexed instrument instruments"
                ))
            })
    }
}

impl IndexedInstruments {
    /// The unindexed form of an indexed `instrument`, with each [`AssetIndex`] resolved
    /// positionally against `self.assets`.
    fn unindexed_instrument(
        &self,
        instrument: &Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>,
    ) -> Result<Instrument<ExchangeId, Asset>, IndexError> {
        instrument
            .clone()
            .map_exchange_key(|exchange| exchange.value)
            .map_asset_key_with_lookup(|index| {
                self.assets
                    .get(index.index())
                    .filter(|keyed| keyed.key == *index)
                    .map(|keyed| keyed.value.asset.clone())
                    .ok_or_else(|| {
                        IndexError::AssetIndex(format!(
                            "AssetIndex: {index} of instrument {} is not present in indexed \
                             instrument assets",
                            instrument.name_internal
                        ))
                    })
            })
    }
}

impl Serialize for IndexedInstruments {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.instruments.len()))?;
        for keyed in &self.instruments {
            let instrument = self
                .unindexed_instrument(&keyed.value)
                .map_err(serde::ser::Error::custom)?;
            seq.serialize_element(&instrument)?;
        }
        seq.end()
    }
}

impl TryFrom<Vec<Instrument<ExchangeId, Asset>>> for IndexedInstruments {
    type Error = IndexError;

    /// Builds the collection through [`IndexedInstruments::try_new`].
    fn try_from(instruments: Vec<Instrument<ExchangeId, Asset>>) -> Result<Self, Self::Error> {
        Self::try_new(instruments)
    }
}

impl<I> FromIterator<I> for IndexedInstruments
where
    I: Into<Instrument<ExchangeId, Asset>>,
{
    fn from_iter<Iter>(iter: Iter) -> Self
    where
        Iter: IntoIterator<Item = I>,
    {
        Self::new(iter)
    }
}

fn find_exchange_by_exchange_id(
    haystack: &[Keyed<ExchangeIndex, ExchangeId>],
    needle: &ExchangeId,
) -> Result<ExchangeIndex, IndexError> {
    haystack
        .iter()
        .find_map(|indexed| (indexed.value == *needle).then_some(indexed.key))
        .ok_or_else(|| {
            IndexError::ExchangeIndex(format!(
                "Exchange: {needle} is not present in indexed instrument exchanges: {}",
                list_for_miss(haystack.iter().map(|keyed| keyed.value.to_string()))
            ))
        })
}

fn find_asset_by_exchange_and_name_internal(
    haystack: &[Keyed<AssetIndex, ExchangeAsset<Asset>>],
    needle_exchange: ExchangeId,
    needle_name: &AssetNameInternal,
) -> Result<AssetIndex, IndexError> {
    haystack
        .binary_search_by(|keyed| asset_key(&keyed.value).cmp(&(needle_exchange, needle_name)))
        .ok()
        .and_then(|position| haystack.get(position))
        .map(|keyed| keyed.key)
        .ok_or_else(|| {
            IndexError::AssetIndex(format!(
                "Asset: ({needle_exchange}, {needle_name}) is not present in indexed instrument \
                 assets: {}",
                list_for_miss(haystack.iter().map(|keyed| format!(
                    "({}, {})",
                    keyed.value.exchange, keyed.value.asset.name_internal
                )))
            ))
        })
}

/// The key an indexed instrument is sorted by and found by: its execution exchange and
/// `name_internal`. [`IndexedInstrumentsBuilder::try_build`] sorts by it explicitly and rejects a
/// duplicate `name_internal`, so it is strictly increasing over
/// [`IndexedInstruments::instruments`], which is what lets [`IndexedInstruments::find_instrument_index`]
/// binary-search.
fn instrument_key(
    keyed: &Keyed<InstrumentIndex, Instrument<Keyed<ExchangeIndex, ExchangeId>, AssetIndex>>,
) -> (ExchangeId, &InstrumentNameInternal) {
    (keyed.value.exchange.value, &keyed.value.name_internal)
}

/// The key an asset is sorted by and found by: its exchange and `name_internal`, which
/// [`IndexedInstrumentsBuilder::try_build`] makes unique, so assets can be binary-searched as
/// instruments are (see [`instrument_key`]).
fn asset_key(asset: &ExchangeAsset<Asset>) -> (ExchangeId, &AssetNameInternal) {
    (asset.exchange, &asset.asset.name_internal)
}

/// How many entries a lookup miss's error lists before it gives the rest as a count.
pub const MISS_LISTED: usize = 20;

/// `entries` as a list of at most [`MISS_LISTED`] entries, followed by how many more there are:
/// `[a, b, ... and 3 more]`.
///
/// For the message of an [`IndexError`] miss. It names what the collection holds without growing
/// with it: a caller that asks whether an instrument is listed, and handles the miss, pays for the
/// message every time. Only the listed entries are consumed, but build the message lazily
/// (`ok_or_else`) all the same, so a hit formats nothing.
pub fn list_for_miss(entries: impl ExactSizeIterator<Item = String>) -> String {
    let total = entries.len();
    let mut listed = entries.take(MISS_LISTED).collect::<Vec<_>>().join(", ");
    if total > MISS_LISTED {
        listed.push_str(&format!(", ... and {} more", total - MISS_LISTED));
    }
    format!("[{listed}]")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    use crate::{
        Underlying,
        asset::Asset,
        exchange::ExchangeId,
        instrument::{
            kind::InstrumentKind, name::InstrumentNameExchange, quote::InstrumentQuoteAsset,
        },
        test_utils::{exchange_asset, instrument},
    };
    use rust_decimal::Decimal;

    #[test]
    fn test_indexed_instruments_new() {
        // Test creating empty IndexedInstruments
        let empty = IndexedInstruments::new(std::iter::empty::<Instrument<ExchangeId, Asset>>());
        assert!(empty.exchanges().is_empty());
        assert!(empty.assets().is_empty());
        assert!(empty.instruments().is_empty());

        // Test creating with single instrument
        let instrument = instrument(ExchangeId::BinanceSpot, "btc", "usdt");
        let actual = IndexedInstruments::new(std::iter::once(instrument));

        assert_eq!(actual.exchanges().len(), 1);
        assert_eq!(actual.assets().len(), 2); // BTC and USDT
        assert_eq!(actual.instruments().len(), 1);

        // Verify exchanges indexes
        assert_eq!(actual.exchanges()[0].value, ExchangeId::BinanceSpot);

        // Verify asset indexes
        assert_eq!(
            actual.assets()[0].value,
            exchange_asset(ExchangeId::BinanceSpot, "btc"),
        );
        assert_eq!(
            actual.assets()[1].value,
            exchange_asset(ExchangeId::BinanceSpot, "usdt"),
        );

        // Very instrument indexes
        assert_eq!(
            actual.instruments()[0].value,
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
    fn test_indexed_instruments_multiple() {
        let instruments = vec![
            instrument(ExchangeId::BinanceSpot, "BTC", "USDT"),
            instrument(ExchangeId::BinanceSpot, "ETH", "USDT"),
            instrument(ExchangeId::Coinbase, "BTC", "USD"),
        ];

        let indexed = IndexedInstruments::new(instruments);

        // Should have 2 exchanges, 4 assets (BTC, ETH, USDT, USD), and 3 instruments
        assert_eq!(indexed.exchanges().len(), 2);
        assert_eq!(indexed.assets().len(), 5);
        assert_eq!(indexed.instruments().len(), 3);

        // Verify exchanges
        let exchanges: Vec<_> = indexed.exchanges().iter().map(|e| e.value).collect();
        assert!(exchanges.contains(&ExchangeId::BinanceSpot));
        assert!(exchanges.contains(&ExchangeId::Coinbase));
    }

    #[test]
    fn test_find_exchange_index() {
        let instruments = vec![
            instrument(ExchangeId::BinanceSpot, "BTC", "USDT"),
            instrument(ExchangeId::Coinbase, "ETH", "USD"),
        ];
        let indexed = IndexedInstruments::new(instruments);

        // Test finding existing exchanges
        assert!(indexed.find_exchange_index(ExchangeId::BinanceSpot).is_ok());
        assert!(indexed.find_exchange_index(ExchangeId::Coinbase).is_ok());

        // Test finding non-existent exchange
        let err = indexed.find_exchange_index(ExchangeId::Kraken).unwrap_err();
        assert!(matches!(err, IndexError::ExchangeIndex(_)));
    }

    #[test]
    fn test_find_asset_index() {
        let instruments = vec![
            instrument(ExchangeId::BinanceSpot, "BTC", "USDT"),
            instrument(ExchangeId::Coinbase, "ETH", "USD"),
        ];
        let indexed = IndexedInstruments::new(instruments);

        // Test finding existing assets
        assert!(
            indexed
                .find_asset_index(ExchangeId::BinanceSpot, &AssetNameInternal::from("btc"))
                .is_ok()
        );
        assert!(
            indexed
                .find_asset_index(ExchangeId::BinanceSpot, &AssetNameInternal::from("usdt"))
                .is_ok()
        );
        assert!(
            indexed
                .find_asset_index(ExchangeId::Coinbase, &AssetNameInternal::from("eth"))
                .is_ok()
        );

        // Test finding asset with wrong exchange
        let err = indexed
            .find_asset_index(ExchangeId::Kraken, &AssetNameInternal::from("btc"))
            .unwrap_err();
        assert!(matches!(err, IndexError::AssetIndex(_)));

        // Test finding non-existent asset
        let err = indexed
            .find_asset_index(
                ExchangeId::BinanceSpot,
                &AssetNameInternal::from("nonexistent"),
            )
            .unwrap_err();
        assert!(matches!(err, IndexError::AssetIndex(_)));
    }

    #[test]
    fn test_find_instrument_index() {
        let instruments = vec![
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::Coinbase, "eth", "usd"),
        ];

        let indexed = IndexedInstruments::new(instruments);
        let btc_usdt = InstrumentNameInternal::from("binance_spot-btc_usdt");

        // Test finding existing instruments
        assert!(
            indexed
                .find_instrument_index(ExchangeId::BinanceSpot, &btc_usdt)
                .is_ok()
        );

        // Test finding instrument with wrong exchange
        let err = indexed
            .find_instrument_index(ExchangeId::Kraken, &btc_usdt)
            .unwrap_err();
        assert!(matches!(err, IndexError::InstrumentIndex(_)));

        // Test finding non-existent instrument: the error names the instrument sought and lists
        // the instruments searched, not the assets
        let nonexistent = InstrumentNameInternal::from("nonexistent");
        let err = indexed
            .find_instrument_index(ExchangeId::BinanceSpot, &nonexistent)
            .unwrap_err();
        let IndexError::InstrumentIndex(message) = err else {
            panic!("expected IndexError::InstrumentIndex, got {err:?}");
        };
        assert!(message.contains("(binance_spot, nonexistent)"), "{message}");
        assert!(message.contains("binance_spot-btc_usdt"), "{message}");
        assert!(!message.contains("ExchangeAsset"), "{message}");
    }

    #[test]
    fn test_private_find_exchange_by_exchange_id() {
        let exchanges = vec![
            Keyed {
                key: ExchangeIndex(0),
                value: ExchangeId::BinanceSpot,
            },
            Keyed {
                key: ExchangeIndex(1),
                value: ExchangeId::Coinbase,
            },
        ];

        // Test finding existing exchange
        let result = find_exchange_by_exchange_id(&exchanges, &ExchangeId::BinanceSpot);
        assert_eq!(result.unwrap(), ExchangeIndex(0));

        // Test finding non-existent exchange
        let err = find_exchange_by_exchange_id(&exchanges, &ExchangeId::Kraken).unwrap_err();
        assert!(matches!(err, IndexError::ExchangeIndex(_)));
    }

    // An exchange miss names the exchange sought and lists at most 20 of those held.
    #[test]
    fn an_exchange_miss_lists_at_most_twenty_exchanges() {
        let exchanges = [
            ExchangeId::BinanceFuturesCoin,
            ExchangeId::BinanceFuturesUsd,
            ExchangeId::BinanceMargin,
            ExchangeId::BinanceOptions,
            ExchangeId::BinancePortfolioMargin,
            ExchangeId::BinanceSpot,
            ExchangeId::BinanceUs,
            ExchangeId::Bitazza,
            ExchangeId::Bitfinex,
            ExchangeId::Bitflyer,
            ExchangeId::Bitget,
            ExchangeId::Bitmart,
            ExchangeId::BitmartFuturesUsd,
            ExchangeId::Bitmex,
            ExchangeId::Bitso,
            ExchangeId::Bitstamp,
            ExchangeId::Bitvavo,
            ExchangeId::Bithumb,
            ExchangeId::BybitPerpetualsUsd,
            ExchangeId::BybitSpot,
            ExchangeId::Cexio,
        ]
        .into_iter()
        .enumerate()
        .map(|(index, exchange)| Keyed::new(ExchangeIndex(index), exchange))
        .collect::<Vec<_>>();
        assert_eq!(exchanges.len(), 21);

        let Err(IndexError::ExchangeIndex(message)) =
            find_exchange_by_exchange_id(&exchanges, &ExchangeId::Kraken)
        else {
            panic!("expected an ExchangeIndex miss");
        };
        assert!(message.contains("Exchange: kraken "), "{message}");
        assert!(message.contains("binance_futures_coin"), "{message}");
        assert!(message.ends_with(", ... and 1 more]"), "{message}");
        assert!(!message.contains("cexio"), "{message}");
    }

    #[test]
    fn test_private_find_asset_by_exchange_and_name_internal() {
        let assets = vec![
            Keyed {
                key: AssetIndex(0),
                value: ExchangeAsset {
                    exchange: ExchangeId::BinanceSpot,
                    asset: Asset::new_from_exchange("BTC"),
                },
            },
            Keyed {
                key: AssetIndex(1),
                value: ExchangeAsset {
                    exchange: ExchangeId::BinanceSpot,
                    asset: Asset::new_from_exchange("USDT"),
                },
            },
        ];

        // Test finding existing asset
        let result = find_asset_by_exchange_and_name_internal(
            &assets,
            ExchangeId::BinanceSpot,
            &AssetNameInternal::from("btc"),
        );
        assert_eq!(result.unwrap(), AssetIndex(0));

        // Test finding asset with wrong exchange
        let err = find_asset_by_exchange_and_name_internal(
            &assets,
            ExchangeId::Kraken,
            &AssetNameInternal::from("btc"),
        )
        .unwrap_err();
        assert!(matches!(err, IndexError::AssetIndex(_)));

        // Test finding non-existent asset
        let err = find_asset_by_exchange_and_name_internal(
            &assets,
            ExchangeId::BinanceSpot,
            &AssetNameInternal::from("nonexistent"),
        )
        .unwrap_err();
        assert!(matches!(err, IndexError::AssetIndex(_)));
    }

    #[test]
    fn test_duplicates_are_filtered_correctly() {
        // Test with duplicate instruments
        let instruments = vec![
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
        ];
        let indexed = IndexedInstruments::new(instruments);

        // Should deduplicate exchanges and assets
        assert_eq!(indexed.exchanges().len(), 1);
        assert_eq!(indexed.assets().len(), 2);
        assert_eq!(indexed.instruments().len(), 1); // Instruments aren't deduplicated

        // Test with same asset on different exchanges
        let instruments = vec![
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::Coinbase, "btc", "usdt"),
        ];
        let indexed = IndexedInstruments::new(instruments);

        // Should have separate entries for same asset on different exchanges
        assert_eq!(indexed.exchanges().len(), 2);
        assert_eq!(indexed.assets().len(), 4); // BTC and USDT on both exchanges
        assert_eq!(indexed.instruments().len(), 2);
    }

    /// A multi-exchange set exercising every key `map_exchange_key` and
    /// `map_asset_key_with_lookup` touch: a data venue on an exchange no instrument executes on,
    /// a perpetual settled in an asset its underlying does not name, and a spec whose quantity is
    /// denominated in an asset only the spec names.
    fn serde_fixture() -> Vec<Instrument<ExchangeId, Asset>> {
        use crate::instrument::{
            data_venue::DataVenue,
            kind::perpetual::PerpetualContract,
            spec::{
                InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice,
                InstrumentSpecQuantity, OrderQuantityUnits,
            },
        };

        let mut kraken_eth_usd = instrument(ExchangeId::Kraken, "eth", "usd");
        kraken_eth_usd.spec = Some(InstrumentSpec::new(
            InstrumentSpecPrice::new(Decimal::ONE, Decimal::ONE),
            InstrumentSpecQuantity::new(
                OrderQuantityUnits::Asset(Asset::new_from_exchange("eth_lot")),
                Decimal::ONE,
                Decimal::ONE,
            ),
            InstrumentSpecNotional::new(Decimal::ONE),
        ));

        vec![
            kraken_eth_usd,
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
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
            .with_data_venue(DataVenue::new_same_name(ExchangeId::LseEquities)),
            Instrument::new(
                ExchangeId::BinanceFuturesUsd,
                "binance_futures_usd-btc_usdt-perp",
                "BTCUSDT",
                Underlying::new(
                    Asset::new_from_exchange("btc"),
                    Asset::new_from_exchange("usdt"),
                ),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Perpetual(PerpetualContract {
                    contract_size: Decimal::ONE,
                    settlement_asset: Asset::new_from_exchange("usdc"),
                }),
                None,
            ),
        ]
    }

    #[test]
    fn test_serde_round_trip_reproduces_the_same_indices() {
        let indexed = IndexedInstruments::new(serde_fixture());

        let json = serde_json::to_string(&indexed).unwrap();
        let restored: IndexedInstruments = serde_json::from_str(&json).unwrap();

        assert_eq!(restored, indexed);
        // The spec-only asset is registered again on the way back in.
        assert!(
            restored
                .find_asset_index(ExchangeId::Kraken, &AssetNameInternal::from("eth_lot"))
                .is_ok()
        );
        // The data venue is indexed although no instrument executes on it.
        assert!(
            restored
                .exchanges()
                .iter()
                .any(|keyed| keyed.value == ExchangeId::LseEquities)
        );
    }

    #[test]
    fn test_serialises_as_the_plain_instrument_list() {
        let instruments = serde_fixture();
        let indexed = IndexedInstruments::new(instruments.clone());

        // Building sorts the instruments, so the list is written in index order.
        let mut expected = instruments;
        expected.sort();

        assert_eq!(
            serde_json::to_value(&indexed).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }

    #[test]
    fn test_deserialise_rejects_a_duplicate_name_internal() {
        let mut instruments = vec![
            instrument(ExchangeId::BinanceSpot, "btc", "usdt"),
            instrument(ExchangeId::BinanceSpot, "eth", "usdt"),
        ];
        instruments[1].name_internal = instruments[0].name_internal.clone();
        let json = serde_json::to_string(&instruments).unwrap();

        let err = serde_json::from_str::<IndexedInstruments>(&json)
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate InstrumentNameInternal"), "{err}");
    }

    #[test]
    fn test_deserialise_rejects_a_non_positive_contract_size() {
        let mut instruments = serde_fixture();
        for instrument in &mut instruments {
            if let InstrumentKind::Perpetual(contract) = &mut instrument.kind {
                contract.contract_size = Decimal::ZERO;
            }
        }
        let json = serde_json::to_string(&instruments).unwrap();

        let err = serde_json::from_str::<IndexedInstruments>(&json)
            .unwrap_err()
            .to_string();
        assert!(err.contains("contract_size"), "{err}");
    }

    #[test]
    fn test_deserialise_rejects_the_former_index_bearing_format() {
        // The derive this replaced wrote the private index tables. That format can declare
        // indices that disagree with their positions, so it no longer loads at all.
        let json =
            r#"{"exchanges":[{"key":0,"value":"binance_spot"}],"assets":[],"instruments":[]}"#;
        assert!(serde_json::from_str::<IndexedInstruments>(json).is_err());
    }

    /// Instruments on three exchanges, given in scrambled order, whose `name_exchange` and assets
    /// sort opposite to their `name_internal`, so only the `(exchange, name_internal)` order puts
    /// them where the lookups search. Names carry no exchange prefix and interleave across the
    /// exchanges (`n000` on one, `n001` on the next), so ordering by name alone differs from
    /// ordering by exchange then name.
    fn scrambled_instruments() -> Vec<Instrument<ExchangeId, Asset>> {
        const PER_EXCHANGE: usize = 23;
        let exchanges = [
            ExchangeId::Kraken,
            ExchangeId::BinanceSpot,
            ExchangeId::AlpacaBroker,
        ];
        let total = PER_EXCHANGE * exchanges.len();
        (0..total)
            // A stride coprime to `total` visits every instrument once, out of order.
            .map(|i| (i * 31) % total)
            .map(|i| {
                let exchange = exchanges[i % exchanges.len()];
                let reversed = total - i;
                Instrument::new(
                    exchange,
                    InstrumentNameInternal::new(format!("n{i:03}")),
                    InstrumentNameExchange::from(format!("X{reversed:03}")),
                    Underlying::new(
                        Asset::new(format!("b{i:03}"), format!("Z{reversed:03}")),
                        Asset::new("usd", "USD"),
                    ),
                    InstrumentQuoteAsset::UnderlyingQuote,
                    InstrumentKind::Spot,
                    None,
                )
            })
            .collect()
    }

    fn assert_every_lookup_resolves(indexed: &IndexedInstruments) {
        for keyed in indexed.instruments() {
            let exchange = keyed.value.exchange.value;
            let name = &keyed.value.name_internal;
            assert_eq!(
                indexed.find_instrument_index(exchange, name).unwrap(),
                keyed.key,
                "{name}"
            );
            assert_eq!(indexed.find_instrument(keyed.key).unwrap(), &keyed.value);
        }
        for keyed in indexed.assets() {
            let asset = &keyed.value;
            assert_eq!(
                indexed
                    .find_asset_index(asset.exchange, &asset.asset.name_internal)
                    .unwrap(),
                keyed.key,
                "{} on {}",
                asset.asset.name_internal,
                asset.exchange
            );
            assert_eq!(indexed.find_asset(keyed.key).unwrap(), asset);
        }
        for keyed in indexed.exchanges() {
            assert_eq!(indexed.find_exchange(keyed.key).unwrap(), keyed.value);
            assert_eq!(indexed.find_exchange_index(keyed.value).unwrap(), keyed.key);
        }
    }

    #[test]
    fn every_instrument_asset_and_exchange_resolves_by_name_and_by_index() {
        let instruments = scrambled_instruments();
        let indexed = IndexedInstruments::new(instruments.clone());
        assert_eq!(indexed.instruments().len(), instruments.len());
        // Each instrument's own base, and one `usd` per exchange.
        assert_eq!(indexed.assets().len(), instruments.len() + 3);
        assert_every_lookup_resolves(&indexed);

        // Built in the reverse order, the collection and its indices are the same.
        let reversed = IndexedInstruments::new(instruments.into_iter().rev());
        assert_eq!(reversed, indexed);
    }

    #[test]
    fn every_lookup_resolves_after_a_serde_round_trip() {
        let indexed = IndexedInstruments::new(scrambled_instruments());
        let json = serde_json::to_string(&indexed).unwrap();
        let round_tripped = serde_json::from_str::<IndexedInstruments>(&json).unwrap();
        assert_eq!(round_tripped, indexed);
        assert_every_lookup_resolves(&round_tripped);
    }

    #[test]
    fn a_name_before_between_or_after_the_listed_ones_misses() {
        let indexed = IndexedInstruments::new(scrambled_instruments());
        for exchange in indexed.exchanges().iter().map(|keyed| keyed.value) {
            // Before the first and after the last of each exchange's names, and names that sort
            // between two listed ones: on Kraken between its own `n000` and `n003`, elsewhere
            // before the exchange's first.
            for name in ["", "a", "n000a", "n0005", "z"] {
                let name = InstrumentNameInternal::new(name);
                assert!(
                    matches!(
                        indexed.find_instrument_index(exchange, &name),
                        Err(IndexError::InstrumentIndex(_))
                    ),
                    "{name} on {exchange}"
                );
            }
            for name in ["", "a", "b000a", "b0005", "z"] {
                let name = AssetNameInternal::new(name);
                assert!(
                    matches!(
                        indexed.find_asset_index(exchange, &name),
                        Err(IndexError::AssetIndex(_))
                    ),
                    "{name} on {exchange}"
                );
            }
        }

        // Every listed instrument and base asset misses on each exchange other than its own.
        for keyed in indexed.instruments() {
            let instrument = &keyed.value;
            for other in indexed
                .exchanges()
                .iter()
                .map(|keyed| keyed.value)
                .filter(|exchange| *exchange != instrument.exchange.value)
            {
                assert!(matches!(
                    indexed.find_instrument_index(other, &instrument.name_internal),
                    Err(IndexError::InstrumentIndex(_))
                ));
                let base = indexed
                    .find_asset(instrument.underlying.base)
                    .unwrap()
                    .asset
                    .name_internal
                    .clone();
                assert!(matches!(
                    indexed.find_asset_index(other, &base),
                    Err(IndexError::AssetIndex(_))
                ));
            }
        }
    }

    // The build numbers instruments and assets in their derived `Ord` order, as it did before it
    // named its sort key: an index assigned before is the index assigned now.
    #[test]
    fn the_build_numbers_instruments_and_assets_in_their_derived_order() {
        let instruments = scrambled_instruments();
        let indexed = IndexedInstruments::new(instruments.clone());

        let mut sorted = instruments;
        sorted.sort();
        assert_eq!(
            indexed
                .instruments()
                .iter()
                .map(|keyed| &keyed.value.name_internal)
                .collect::<Vec<_>>(),
            sorted
                .iter()
                .map(|instrument| &instrument.name_internal)
                .collect::<Vec<_>>()
        );

        let assets = indexed
            .assets()
            .iter()
            .map(|keyed| keyed.value.clone())
            .collect::<Vec<_>>();
        let mut sorted = assets.clone();
        sorted.sort();
        assert_eq!(assets, sorted);
    }

    #[test]
    fn an_index_past_the_collection_misses() {
        let indexed = IndexedInstruments::new(scrambled_instruments());
        let instruments = indexed.instruments().len();
        let assets = indexed.assets().len();
        let exchanges = indexed.exchanges().len();
        assert!(matches!(
            indexed.find_instrument(InstrumentIndex(instruments)),
            Err(IndexError::InstrumentIndex(_))
        ));
        assert!(matches!(
            indexed.find_asset(AssetIndex(assets)),
            Err(IndexError::AssetIndex(_))
        ));
        assert!(matches!(
            indexed.find_exchange(ExchangeIndex(exchanges)),
            Err(IndexError::ExchangeIndex(_))
        ));
    }

    #[test]
    fn a_miss_lists_at_most_twenty_entries_then_a_count() {
        let entries = |n: usize| (0..n).map(|i| format!("e{i:02}")).collect::<Vec<_>>();

        assert_eq!(list_for_miss(entries(0).into_iter()), "[]");
        let twenty = list_for_miss(entries(20).into_iter());
        assert!(
            twenty.starts_with("[e00, e01, ") && twenty.ends_with(", e19]"),
            "{twenty}"
        );
        assert!(!twenty.contains("more"), "{twenty}");
        let twenty_one = list_for_miss(entries(21).into_iter());
        assert!(
            twenty_one.ends_with(", e19, ... and 1 more]"),
            "{twenty_one}"
        );
        assert!(!twenty_one.contains("e20"), "{twenty_one}");

        // A miss in a large collection names the instrument sought and a bounded list.
        let indexed = IndexedInstruments::new(scrambled_instruments());
        let total = indexed.instruments().len();
        let Err(IndexError::InstrumentIndex(message)) =
            indexed.find_instrument_index(ExchangeId::Kraken, &InstrumentNameInternal::new("x"))
        else {
            panic!("expected an InstrumentIndex miss");
        };
        assert!(message.contains("(kraken, x)"), "{message}");
        assert!(
            message.ends_with(&format!(", ... and {} more]", total - 20)),
            "{message}"
        );
        let Err(IndexError::AssetIndex(message)) =
            indexed.find_asset_index(ExchangeId::Kraken, &AssetNameInternal::new("x"))
        else {
            panic!("expected an AssetIndex miss");
        };
        assert!(
            message.ends_with(&format!(", ... and {} more]", indexed.assets().len() - 20)),
            "{message}"
        );
    }
}
