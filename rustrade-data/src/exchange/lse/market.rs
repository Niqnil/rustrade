use super::Lse;
use crate::exchange::lse::error::LseError;
use crate::exchange::osi;
use crate::subscription::candle::CandleInterval;
use crate::{Identifier, instrument::MarketInstrumentData, subscription::Subscription};
use rustrade_instrument::asset::name::AssetNameInternal;
use rustrade_instrument::instrument::name::InstrumentNameExchange;
use rustrade_instrument::instrument::quote::InstrumentQuoteAsset;
use rustrade_instrument::{
    Keyed, Underlying, asset::name::AssetNameExchange, exchange::ExchangeId,
    index::IndexedInstruments, instrument::InstrumentIndex,
    instrument::market_data::MarketDataInstrument,
    instrument::market_data::kind::MarketDataInstrumentKind,
};
use smol_str::{SmolStr, StrExt, format_smolstr};

/// A market of LSE Data 3.0, as `/v3/markets` lists it. Every history call names one.
///
/// Sent as the provider's folder name ([`as_str`](Self::as_str)), which is what every `/v3` route
/// takes as `market`. `#[non_exhaustive]` because the provider adds markets: three more (Eurex,
/// London and Toronto exchange feeds) are listed as coming soon.
///
/// [`Nasdaq`](Self::Nasdaq) and [`Cme`](Self::Cme) are exchange feeds sold as their own plans; a
/// key without one is refused with `403 plan-required`. [`Kalshi`](Self::Kalshi) is listed under
/// a paid tier.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[non_exhaustive]
pub enum LseMarketCode {
    /// US stocks and ETFs.
    UsStocks,
    /// UK stocks.
    UkStocks,
    /// Canadian stocks.
    CaStocks,
    /// European stocks (candles only).
    EuStocks,
    /// US option contracts, with Greeks.
    UsOptions,
    /// Continuous futures, such as `SP500` and `CRUDEOIL` (no contract chain or expiry).
    Futures,
    /// Indices.
    Indices,
    /// Forex pairs, spelt `EUR_USD` (candles only).
    Forex,
    /// Commodities, spelt `XAU/USD` (candles only).
    Commodities,
    /// Cryptocurrencies, spelt `BTCUSDT`.
    Crypto,
    /// Nasdaq TotalView (an exchange plan).
    Nasdaq,
    /// CME Group contracts, spelt `ESZ6` (an exchange plan).
    Cme,
    /// Kalshi prediction-market contracts, spelt `ACPI-22-B3.5` (a paid tier). Each contract is a
    /// yes-or-no question that settles at one US dollar or nothing.
    ///
    /// Prices are passed through as the provider reports them. It documents no price unit for
    /// this market, and none has been checked against its data, so confirm whether a price is in
    /// dollars or in cents before valuing a position on it.
    Kalshi,
}

impl LseMarketCode {
    /// Every market this integration knows, in the provider's listing order.
    pub const ALL: [Self; 13] = [
        Self::Futures,
        Self::UsStocks,
        Self::UkStocks,
        Self::CaStocks,
        Self::Indices,
        Self::Nasdaq,
        Self::Cme,
        Self::Forex,
        Self::Commodities,
        Self::EuStocks,
        Self::UsOptions,
        Self::Crypto,
        Self::Kalshi,
    ];

    /// The provider's folder name, sent as `market` on every `/v3` route.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::UsStocks => "us_stocks",
            Self::UkStocks => "uk_stocks",
            Self::CaStocks => "ca_stocks",
            Self::EuStocks => "eu_stocks",
            Self::UsOptions => "us_options",
            Self::Futures => "futures",
            Self::Indices => "indices",
            Self::Forex => "forex",
            Self::Commodities => "commodities",
            Self::Crypto => "crypto",
            Self::Nasdaq => "nasdaq",
            Self::Cme => "cme",
            Self::Kalshi => "kalshi",
        }
    }
}

/// The REST spelling of an instrument registered under its websocket spelling.
///
/// LSE spells one instrument two ways: the websocket's (`EUR/USD`, `VOD.L`, `SP500.F`, `BTC/USD`,
/// `AAPL261120C00100000`), which is what instruments are registered under so live ticks match
/// without translation, and the REST catalogue's (`EUR_USD`, `VOD`, `SP500`, `BTCUSDT`,
/// `AAPL  261120C00100000`), which every `/v3` market data route takes. This maps the first to the
/// second for `market`:
///
/// | Market | Websocket | REST |
/// |---|---|---|
/// | forex | `EUR/USD` | `EUR_USD` |
/// | futures | `SP500.F` | `SP500` |
/// | UK, EU, Canadian stocks | `VOD.L`, `ASML.EU`, `RY.TO` | `VOD`, `ASML`, `RY` |
/// | crypto | `BTC/USD` | `BTCUSDT` |
/// | US options | `AAPL261120C00100000` | `AAPL  261120C00100000` |
/// | anything else | unchanged | unchanged |
///
/// # ⚠️ Crypto is listed against Tether on REST
/// The provider labels a crypto pair `/USD` on the websocket and lists it against Tether on REST
/// (`BTC/USD` is `BTCUSDT`), as its own client maps it. A candle fetched for `BTC/USD` is therefore
/// a `USDT` price on an instrument registered in `USD`: close, but not the same asset. A pair
/// quoted in anything but `USD` maps to its base and quote run together (`ETH/BTC` is `ETHBTC`).
///
/// # Errors
/// [`LseError::InvalidInput`] when `symbol` lacks the websocket form its market needs: no `.L`,
/// `.EU`, `.TO` or `.F` suffix, no `/` in a forex or crypto pair, or not an OSI option symbol. Such
/// a name is probably registered under the REST spelling, which the quote-asset check could not
/// verify.
pub fn rest_symbol_for(market: LseMarketCode, symbol: &str) -> Result<SmolStr, LseError> {
    let invalid = |form: &str| LseError::InvalidInput {
        message: format!(
            "{symbol:?} is not a {market} symbol in the websocket form {form}, which LSE \
             instruments are registered under"
        ),
    };
    let strip = |suffix: &str| {
        symbol
            .len()
            .checked_sub(suffix.len())
            .filter(|&split| split > 0)
            .and_then(|split| {
                let (head, tail) = (symbol.get(..split)?, symbol.get(split..)?);
                tail.eq_ignore_ascii_case(suffix)
                    .then(|| SmolStr::new(head))
            })
    };

    match market {
        LseMarketCode::Forex => symbol
            .split_once('/')
            .map(|(base, quote)| format_smolstr!("{base}_{quote}"))
            .ok_or_else(|| invalid("`EUR/USD`")),
        LseMarketCode::Futures => strip(".F").ok_or_else(|| invalid("`SP500.F`")),
        LseMarketCode::UkStocks => strip(".L").ok_or_else(|| invalid("`VOD.L`")),
        LseMarketCode::EuStocks => strip(".EU").ok_or_else(|| invalid("`ASML.EU`")),
        LseMarketCode::CaStocks => strip(".TO").ok_or_else(|| invalid("`RY.TO`")),
        LseMarketCode::Crypto => symbol
            .split_once('/')
            .map(|(base, quote)| {
                if quote.eq_ignore_ascii_case("USD") {
                    format_smolstr!("{base}USDT")
                } else {
                    format_smolstr!("{base}{quote}")
                }
            })
            .ok_or_else(|| invalid("`BTC/USD`")),
        LseMarketCode::UsOptions => crate::exchange::lse::options::rest_symbol(symbol)
            .ok_or_else(|| invalid("`AAPL261120C00100000`")),
        LseMarketCode::UsStocks
        | LseMarketCode::Indices
        | LseMarketCode::Commodities
        | LseMarketCode::Nasdaq
        | LseMarketCode::Cme
        | LseMarketCode::Kalshi => Ok(SmolStr::new(symbol)),
    }
}

impl std::fmt::Display for LseMarketCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for LseMarketCode {
    type Err = LseError;

    /// Parse a folder name, as `/v3/markets` and `/v3/usage` spell it.
    ///
    /// # Errors
    /// [`LseError::UnknownMarket`] for a folder this integration does not know, such as a market
    /// the provider added since.
    fn from_str(folder: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|market| market.as_str() == folder)
            .ok_or_else(|| LseError::UnknownMarket(folder.to_owned()))
    }
}

/// Suffixes that look like a venue suffix but are not, and therefore must not select a quote
/// currency.
///
/// `A` and `B` are US **share classes** (`BRK.B`, `BF.A`, `HEI.A`); `F` marks a continuous futures
/// proxy. Listing them is documentation — [`quote_asset`] defaults to USD for any unrecognised
/// suffix — but the naive `.`-split venue parse they defeat is a real trap, so they are named.
///
/// Test-only because the default arm already handles them: nothing in the parse needs to consult
/// this list, only the test that pins the behaviour it describes.
#[cfg(test)]
const NON_VENUE_SUFFIXES: [&str; 3] = ["A", "B", "F"];

/// Returns the quote asset for a London Strategic Edge display symbol.
///
/// Pair-shaped symbols (`EUR/USD`, `XAU/USD`, `SPX500/USD`) state their quote directly. Bare
/// tickers do not, so the quote is derived from the venue suffix, defaulting to USD. The provider
/// publishes no currency for a listing, on any surface.
///
/// # ⚠️ `.L` symbols are quoted in PENCE, not pounds
/// London listings are quoted in pence and the provider's catalog reports no unit, so `.L` symbols
/// map to **GBX** (penny sterling), a *distinct asset from GBP*. This is not cosmetic: `BP.L`
/// prints ~548 where BP trades around £5.48, so quoting these in GBP would inflate notional, fees,
/// unrealised PnL and every balance by 100×, silently. Prices are passed through exactly as the
/// provider reports them — in pence — and it is the asset that carries the scale.
///
/// Note that GBX must be spelled distinctly rather than cased differently (`GBp`): asset names are
/// lowercased internally, so `GBp` and `GBP` would be one and the same asset.
///
/// # Venue suffixes
/// `.L` → GBX, `.TO` → CAD, `.T` → JPY, `.HK` → HKD, `.NS` → INR, `.AX` → AUD, `.KS` → KRW,
/// `.TW` → TWD. Everything else — including the share-class suffixes `.A`/`.B` and the
/// continuous-futures `.F` — is USD. Suffix matching is **case-insensitive**, so `bp.l` and
/// `BP.L` agree; defaulting a mis-cased London ticker to USD would be the 100× error above. The
/// suffix is *not* stripped from the base asset; see [`underlying`].
///
/// # Errors
/// [`LseError::UnknownQuoteAsset`] for a European listing (`.EU`). The provider files listings
/// from several European venues under that one suffix, not all of them quoted in euros, so no
/// currency can be derived from it.
pub fn quote_asset(symbol: &str) -> Result<AssetNameExchange, LseError> {
    if let Some((_, quote)) = symbol.split_once('/') {
        return Ok(AssetNameExchange::new(quote.to_uppercase_smolstr()));
    }

    // The suffix is case-normalised before matching. Matching the literals directly would send a
    // lowercase `bp.l` to the USD default -- silently, and with exactly the 100x consequence the
    // warning above describes. Venue suffixes are at most two ASCII characters, so the uppercased
    // copy stays inline in the `SmolStr` and does not allocate.
    let quote = match symbol.rsplit_once('.') {
        Some((_, suffix)) => match suffix.to_uppercase_smolstr().as_str() {
            "L" => "GBX",
            "TO" => "CAD",
            "EU" => {
                return Err(LseError::UnknownQuoteAsset {
                    symbol: symbol.to_owned(),
                });
            }
            "T" => "JPY",
            "HK" => "HKD",
            "NS" => "INR",
            "AX" => "AUD",
            "KS" => "KRW",
            "TW" => "TWD",
            // Unrecognised suffix or share class.
            _ => "USD",
        },
        // No suffix at all.
        None => "USD",
    };

    Ok(AssetNameExchange::new(quote))
}

/// Splits a London Strategic Edge display symbol into its base and quote assets.
///
/// Pair-shaped symbols split at the `/`. Bare tickers take the whole symbol as the base —
/// **including any venue suffix** — and derive the quote via [`quote_asset`].
///
/// The suffix is retained deliberately: stripping it would merge a London listing and a
/// same-ticker US listing into one asset on one exchange, despite different currencies and
/// different economics.
///
/// # Errors
/// [`LseError::UnknownQuoteAsset`] when [`quote_asset`] cannot name the quote.
pub fn underlying(symbol: &str) -> Result<Underlying<AssetNameExchange>, LseError> {
    let quote = quote_asset(symbol)?;

    let base = match symbol.split_once('/') {
        Some((base, _)) => base,
        None => symbol,
    };

    Ok(Underlying::new(
        AssetNameExchange::new(base.to_uppercase_smolstr()),
        quote,
    ))
}

/// Resolve the [`InstrumentIndex`] a display symbol was registered under.
///
/// Matched on the data side — each instrument's
/// [`data_exchange`](rustrade_instrument::instrument::Instrument::data_exchange) and
/// [`data_name_exchange`](rustrade_instrument::instrument::Instrument::data_name_exchange) — since
/// `exchange` names where the prices come from. An instrument executed on another venue and priced
/// here through a `DataVenue` therefore resolves; one with no `DataVenue` is priced where it is
/// executed, so it resolves by its own exchange and name.
///
/// # Why derive it rather than accept one
/// [`InstrumentIndex`] is a public, unbounded `usize`, and engine state indexes positionally — a
/// fabricated index attributes a symbol's prices to a different instrument, or panics. Deriving it
/// from the registry the engine was actually built with makes both unrepresentable, and catches the
/// typo (`BP` for `BP.L`) that would otherwise yield an instrument that silently never marks.
///
/// # The quote asset is checked here too
/// This is where the provider's view of a symbol and the caller's registry meet, so it is where a
/// disagreement between them is visible. The provider publishes no unit alongside a price, which
/// makes the registered asset *the* unit: a `.L` listing registered against `gbp` rather than the
/// `gbx` [`quote_asset`] derives for it books pence as pounds, and every notional, fee, PnL and
/// balance downstream is 100× wrong with nothing to object. See [`quote_asset`] for why London
/// listings are a distinct asset rather than a scaled one.
///
/// The instrument's *pricing* asset is what is compared — [`InstrumentQuoteAsset::UnderlyingBase`]
/// selects the base — because that is the one the provider's number is denominated in.
///
/// # This is the ingest path's obligation, and the check reaches only its callers
/// [`LseCandleSource::resolve`](super::backtest::LseCandleSource::resolve) performs it on the
/// candle-replay path. On the export path `parquet::read_export` does **not**: it takes its
/// `instrument` argument on trust, and callers should obtain that argument here. Constructing an
/// [`InstrumentIndex`] by hand and passing it to either bypasses this
/// — [`LseCandleSource::new`](super::backtest::LseCandleSource::new) exists for callers who have no
/// registry to check against, and carries no protection.
///
/// It lives in this module rather than in `parquet` because it is registry symbology, not artifact
/// decoding: the candle path needs it and is **not** gated behind `lse-parquet`, so a consumer
/// building with `--features lse` alone could not otherwise reach it. Those two references are
/// deliberately not intra-doc links for the same reason — the item they name is absent from that
/// build.
///
/// # Errors
/// - [`LseError::UnknownInstrument`] if no instrument is priced on `exchange` under `symbol`,
///   listing the symbols that are.
/// - [`LseError::AmbiguousInstrument`] if more than one is, such as one listing executed on two
///   venues and priced here for both. A candle source feeds a single instrument, so nothing here
///   can choose between them.
/// - [`LseError::QuoteAssetMismatch`] if it does, but prices it in a different asset than the
///   provider quotes that symbol in.
/// - [`LseError::UnknownQuoteAsset`] if no quote asset can be derived for `symbol` (a `.EU`
///   listing), so the check cannot be made.
pub fn instrument_index_for(
    instruments: &IndexedInstruments,
    exchange: ExchangeId,
    symbol: &str,
) -> Result<InstrumentIndex, LseError> {
    let wanted = InstrumentNameExchange::new(symbol);

    let priced_here = || {
        instruments
            .instruments()
            .iter()
            .filter(move |keyed| keyed.value.data_exchange().value == exchange)
    };

    let mut matches = priced_here().filter(|keyed| *keyed.value.data_name_exchange() == wanted);
    let instrument = matches.next().ok_or_else(|| LseError::UnknownInstrument {
        symbol: symbol.to_owned(),
        exchange,
        registered: priced_here()
            .map(|keyed| keyed.value.data_name_exchange().to_string())
            .collect::<Vec<_>>()
            .join(", "),
    })?;
    if matches.next().is_some() {
        return Err(LseError::AmbiguousInstrument {
            symbol: symbol.to_owned(),
            exchange,
            instruments: priced_here()
                .filter(|keyed| *keyed.value.data_name_exchange() == wanted)
                .map(|keyed| keyed.value.name_internal.to_string())
                .collect::<Vec<_>>()
                .join(", "),
        });
    }

    let pricing_asset = match instrument.value.quote {
        InstrumentQuoteAsset::UnderlyingQuote => instrument.value.underlying.quote,
        InstrumentQuoteAsset::UnderlyingBase => instrument.value.underlying.base,
    };

    // An `AssetIndex` held by an indexed instrument was issued by this same registry, so the
    // lookup cannot miss; treating a miss as a mismatch would report the wrong problem, so it is
    // mapped to the registry's own error rather than folded in.
    let registered =
        instruments
            .find_asset(pricing_asset)
            .map_err(|error| LseError::UnknownInstrument {
                symbol: symbol.to_owned(),
                exchange,
                registered: error.to_string(),
            })?;

    // Compared on `name_internal`: that is the identity the engine keys assets by, so `GBX` and
    // `gbx` are one asset and `GBP` is a different one — which is exactly the distinction that
    // matters here.
    let expected = AssetNameInternal::new(quote_asset(symbol)?.name().clone());
    if registered.asset.name_internal != expected {
        return Err(LseError::QuoteAssetMismatch {
            symbol: symbol.to_owned(),
            exchange,
            expected: expected.to_string(),
            registered: registered.asset.name_internal.to_string(),
        });
    }

    Ok(instrument.key)
}

/// Returns the provider's spelling of `interval`, or `None` if it does not serve that resolution.
///
/// [`CandleInterval`] is the venue-agnostic union of every resolution any connector in this crate
/// serves. This provider serves **14 of the 19**: it publishes no `2h`, `6h`, `8h`, `12h` or `3d`.
///
/// # ⚠️ The month spelling differs from the shared enum
/// The provider spells one month **`1mo`**, where [`CandleInterval::as_str`] — which follows
/// Binance's kline convention — spells it `1M`. Sending `1M` is not a silent mismatch (it is
/// rejected with a `400`), but the two must not be assumed interchangeable.
///
/// The match is exhaustive rather than defaulting, so adding a [`CandleInterval`] variant forces a
/// decision here instead of silently reporting it unsupported.
#[must_use]
pub fn candle_interval_str(interval: CandleInterval) -> Option<&'static str> {
    match interval {
        CandleInterval::Sec1 => Some("1s"),
        CandleInterval::Sec5 => Some("5s"),
        CandleInterval::Sec15 => Some("15s"),
        CandleInterval::Sec30 => Some("30s"),
        CandleInterval::Min1 => Some("1m"),
        CandleInterval::Min3 => Some("3m"),
        CandleInterval::Min5 => Some("5m"),
        CandleInterval::Min15 => Some("15m"),
        CandleInterval::Min30 => Some("30m"),
        CandleInterval::Hour1 => Some("1h"),
        CandleInterval::Hour4 => Some("4h"),
        CandleInterval::Day1 => Some("1d"),
        CandleInterval::Week1 => Some("1w"),
        // Note the spelling: `1mo`, not the shared enum's `1M`.
        CandleInterval::Month1 => Some("1mo"),
        // Not published by this provider.
        CandleInterval::Hour2
        | CandleInterval::Hour6
        | CandleInterval::Hour8
        | CandleInterval::Hour12
        | CandleInterval::Day3 => None,
    }
}

/// Whether the provider serves candles at `interval`.
#[must_use]
pub fn supports_candle_interval(interval: CandleInterval) -> bool {
    candle_interval_str(interval).is_some()
}

/// How a dataset spells the display symbol the WebSocket subscribes on.
///
/// The provider uses three spellings and each dataset uses exactly one, which is what the
/// per-dataset [`ExchangeId`] split buys at this boundary: the shape is known statically from the
/// connector type, so no runtime discriminator is needed to reconstruct a symbol.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum LseSymbolShape {
    /// `BASE/QUOTE` — FX, crypto and CFDs: `EUR/USD`, `BTC/USD`, `SPX500/USD`, `VIX/USD`.
    Pair,
    /// A bare ticker, venue suffix included — equities and futures: `AAPL`, `BP.L`, `ES.F`.
    Bare,
    /// An unpadded OSI option contract symbol — option contracts: `SPY260930C00700000`.
    ///
    /// Built from the base asset as the root and the instrument's
    /// [`MarketDataInstrumentKind::Option`] contract; the quote asset plays no part. The expiry is
    /// read as a UTC date, so an instant on the New York evening names the next day's contract.
    ///
    /// An instrument that is not an option, or whose contract OSI cannot carry (a root longer than
    /// six characters, an expiry outside 2000–2099, or a strike with more than three decimal
    /// places, not positive, or 100,000 or more), has no OSI symbol. It is given a descriptive
    /// non-OSI one instead, which the subscriber rejects by name before anything is sent.
    OptionContract,
}

/// A London Strategic Edge WebSocket server, and the symbol spelling its dataset uses.
///
/// Implemented by each `LseServer*` marker type. It exists so the symbol reconstruction below can
/// be written once per instrument representation rather than once per representation *per server*,
/// and so each dataset's spelling is declared in exactly one place and cannot drift from it.
pub trait LseServer: crate::exchange::ExchangeServer {
    /// The spelling this dataset's display symbols take.
    const SYMBOL_SHAPE: LseSymbolShape;
}

/// A London Strategic Edge server whose ticks carry a quoted bid and ask.
///
/// Every dataset but options and European equities. The options channel publishes both sides as
/// `null` on every tick, so an [`OrderBooksL1`](crate::subscription::book::OrderBooksL1) stream on
/// it would never produce a quote; European equity ticks carry a bid and an ask the provider models
/// rather than quotes (`spread_basis: "modeled"` on every one), which no top of book should be
/// built from. This bound makes subscribing to either a compile error rather than a silent stream
/// of empty or invented books.
pub trait LseQuoteServer: LseServer {}

/// The venue suffixes of listings the provider catalogues on every socket but streams on none.
///
/// Its catalogue files Asian listings (`0005.HK`, `000270.KS`, `7203.T`, `RELIANCE.NS`, `BHP.AX`,
/// `2330.TW`) under the same `Stocks` label as US ones, yet none of them sent a tick on any of its
/// four sockets when measured, not even the last price a closed listing sends on subscribing.
const UNSTREAMED_SUFFIXES: [&str; 6] = [".HK", ".KS", ".T", ".NS", ".AX", ".TW"];

/// The venue suffixes a connector of its own streams: UK, European, Canadian and futures.
const ROUTED_SUFFIXES: [&str; 4] = [".L", ".EU", ".TO", ".F"];

/// What symbols a connector's socket streams, as the subscriber checks them before subscribing.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(crate) enum Listing {
    /// `BASE/QUOTE`, with a `/`.
    Pair,
    /// A bare ticker ending in this venue suffix: `VOD.L`, `ASML.EU`, `RY.TO`, `SP500.F`.
    Suffixed(&'static str),
    /// A bare US ticker: no suffix another connector streams, and none no socket streams. Share
    /// classes (`BRK.B`) are tickers like any other.
    Domestic,
    /// An OSI option contract, checked by the options path itself.
    OptionContract,
}

/// What a connector streams, declared once per connector.
///
/// Each socket's catalogue holds the same few thousand labelled symbols — US and Asian stocks,
/// ETFs, forex, crypto, commodities, indices — beside its own unlabelled ones, and a socket
/// confirms a symbol it does not stream and then sends nothing for it. Membership of the catalogue
/// therefore cannot tell a misrouted symbol from a routed one; the listing and the category can,
/// for every symbol whose market has a socket of its own.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub(crate) struct Dataset {
    pub(crate) listing: Listing,
    /// The catalogue labels this connector's symbols may carry. Empty where the provider labels
    /// none of them.
    pub(crate) categories: &'static [&'static str],
}

/// Every catalogue label the provider is known to publish.
pub(crate) const CATEGORIES: [&str; 6] = [
    "Stocks",
    "ETFs",
    "Forex",
    "Crypto",
    "Commodities",
    "Indices",
];

/// What the connector stamped `exchange` streams, or `None` if `exchange` is not a London
/// Strategic Edge connector.
///
/// Every connector's server asserts at compile time that it has an entry here (see
/// `impl_lse_server!`), so a connector cannot be added without its guards.
pub(crate) const fn dataset(exchange: ExchangeId) -> Option<Dataset> {
    let (listing, categories): (Listing, &'static [&'static str]) = match exchange {
        ExchangeId::LseFx => (Listing::Pair, &["Forex"]),
        ExchangeId::LseCrypto => (Listing::Pair, &["Crypto"]),
        ExchangeId::LseCfd => (Listing::Pair, &["Indices", "Commodities"]),
        ExchangeId::LseEquities => (Listing::Domestic, &["Stocks", "ETFs"]),
        ExchangeId::LseUkEquities => (Listing::Suffixed(".L"), &["Stocks"]),
        ExchangeId::LseEuEquities => (Listing::Suffixed(".EU"), &["Stocks"]),
        ExchangeId::LseCaEquities => (Listing::Suffixed(".TO"), &["Stocks"]),
        ExchangeId::LseFutures => (Listing::Suffixed(".F"), &[]),
        ExchangeId::LseOptions => (Listing::OptionContract, &[]),
        _ => return None,
    };

    Some(Dataset {
        listing,
        categories,
    })
}

/// Whether `symbol` ends in `suffix`, ignoring case, with a ticker before it.
fn has_suffix(symbol: &str, suffix: &str) -> bool {
    symbol.len() > suffix.len()
        && symbol
            .get(symbol.len() - suffix.len()..)
            .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix))
}

/// Why `symbol` is not one `listing` streams, or `None` if it is.
pub(crate) fn misrouted(listing: Listing, symbol: &str) -> Option<String> {
    match listing {
        Listing::Pair => (!symbol.contains('/')).then(|| "is not a BASE/QUOTE pair".to_owned()),
        Listing::Suffixed(suffix) => {
            (!has_suffix(symbol, suffix)).then(|| format!("does not end in {suffix}"))
        }
        Listing::Domestic => {
            if let Some(suffix) = ROUTED_SUFFIXES
                .into_iter()
                .find(|suffix| has_suffix(symbol, suffix))
            {
                Some(format!(
                    "is a {suffix} listing, streamed by another connector"
                ))
            } else {
                UNSTREAMED_SUFFIXES
                    .into_iter()
                    .find(|suffix| has_suffix(symbol, suffix))
                    .map(|suffix| format!("is a {suffix} listing, which no socket streams"))
            }
        }
        Listing::OptionContract => None,
    }
}

/// A London Strategic Edge display symbol, as the WebSocket expects it.
///
/// This is the provider's websocket spelling (`EUR/USD`, `VOD.L`, `SP500.F`), which instruments are
/// registered under; [`rest_symbol_for`] maps it to the REST spelling.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub struct LseMarket(pub SmolStr);

impl AsRef<str> for LseMarket {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for LseMarket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Reconstruct a display symbol from a registered instrument's assets.
///
/// The provider normalises case server-side (`eur/usd` is confirmed as `EUR/USD`), but the symbol
/// is also the key of the instrument map a tick is resolved through, so it is uppercased here to
/// match what the server will echo back on the tick.
///
/// The base asset's venue suffix is deliberately *not* stripped — see [`underlying`], which retains
/// it for the same reason: `BP.L` and `BP` are different instruments in different currencies.
fn market_symbol(
    shape: LseSymbolShape,
    base: &AssetNameInternal,
    quote: &AssetNameInternal,
    kind: &MarketDataInstrumentKind,
) -> LseMarket {
    match shape {
        LseSymbolShape::Pair => LseMarket(format_smolstr!(
            "{}/{}",
            base.name().to_uppercase_smolstr(),
            quote.name().to_uppercase_smolstr()
        )),
        LseSymbolShape::Bare => LseMarket(base.name().to_uppercase_smolstr()),
        LseSymbolShape::OptionContract => {
            let spelled = match kind {
                MarketDataInstrumentKind::Option(contract) => osi::symbol(base.name(), contract),
                _ => None,
            };

            // `Identifier::id` is infallible, so an instrument with no OSI spelling cannot fail
            // here. It gets a symbol that says why instead, which cannot parse as OSI, so the
            // subscriber's guard rejects the batch naming it before a single subscribe is sent.
            LseMarket(spelled.unwrap_or_else(|| {
                format_smolstr!(
                    "{} (no OSI symbol for {kind})",
                    base.name().to_uppercase_smolstr()
                )
            }))
        }
    }
}

/// An instrument representation a London Strategic Edge subscription can spell as a display symbol.
///
/// Implemented for every instrument type this crate subscribes with: [`MarketDataInstrument`],
/// [`Keyed`] over it, and [`MarketInstrumentData`]. Every [`Subscription`] to an [`Lse`] dataset
/// over an implementor identifies its [`LseMarket`] through it, so one blanket `Identifier` impl
/// covers every dataset and every representation.
///
/// It is also what lets [`DynamicStreams`](crate::streams::builder::dynamic::DynamicStreams) route
/// to this integration: a bound on the instrument type alone implies the identifier for every
/// dataset, where the alternative is one bound per dataset and kind.
pub trait LseInstrument {
    /// The display symbol this instrument subscribes to on a dataset spelling symbols as `shape`.
    fn lse_market(&self, shape: LseSymbolShape) -> LseMarket;
}

impl<Server, Instrument, Kind> Identifier<LseMarket> for Subscription<Lse<Server>, Instrument, Kind>
where
    Server: LseServer,
    Instrument: LseInstrument,
{
    fn id(&self) -> LseMarket {
        self.instrument.lse_market(Server::SYMBOL_SHAPE)
    }
}

impl LseInstrument for MarketDataInstrument {
    fn lse_market(&self, shape: LseSymbolShape) -> LseMarket {
        market_symbol(shape, &self.base, &self.quote, &self.kind)
    }
}

impl<InstrumentKey> LseInstrument for Keyed<InstrumentKey, MarketDataInstrument> {
    fn lse_market(&self, shape: LseSymbolShape) -> LseMarket {
        self.value.lse_market(shape)
    }
}

/// Takes the exchange-side name as given, so it needs no per-dataset shape: the caller has already
/// supplied the provider's own symbol, and there is nothing to reconstruct.
///
/// Case is still normalised, for the same reason the reconstruction path normalises it: the symbol
/// is the instrument-map key a tick resolves through, and the provider echoes `EUR/USD` on the tick
/// however the subscribe spelled it. A lowercase `name_exchange` would be *confirmed*, then tick
/// under a key the map does not hold and deliver nothing — the silent failure the reconstruction
/// path already avoids, and there is no reason for this path to keep it. On a correctly spelled
/// exchange name the call is a no-op.
impl<InstrumentKey> LseInstrument for MarketInstrumentData<InstrumentKey> {
    fn lse_market(&self, _shape: LseSymbolShape) -> LseMarket {
        LseMarket(self.name_exchange.name().to_uppercase_smolstr())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    #[test]
    fn every_market_round_trips_through_its_folder_name() {
        for market in LseMarketCode::ALL {
            assert_eq!(market.as_str().parse::<LseMarketCode>().unwrap(), market);
            assert_eq!(market.to_string(), market.as_str());
        }
    }

    #[test]
    fn websocket_spellings_map_to_rest_spellings() {
        for (market, websocket, rest) in [
            (LseMarketCode::Forex, "EUR/USD", "EUR_USD"),
            (LseMarketCode::Futures, "SP500.F", "SP500"),
            (LseMarketCode::UkStocks, "VOD.L", "VOD"),
            (LseMarketCode::UkStocks, "bp.l", "bp"),
            (LseMarketCode::EuStocks, "ASML.EU", "ASML"),
            (LseMarketCode::CaStocks, "RY.TO", "RY"),
            (LseMarketCode::Crypto, "BTC/USD", "BTCUSDT"),
            (LseMarketCode::Crypto, "ETH/BTC", "ETHBTC"),
            (
                LseMarketCode::UsOptions,
                "AAPL261120C00100000",
                "AAPL  261120C00100000",
            ),
            (LseMarketCode::UsStocks, "AAPL", "AAPL"),
            (LseMarketCode::Commodities, "XAU/USD", "XAU/USD"),
            (LseMarketCode::Kalshi, "ACPI-22-B3.5", "ACPI-22-B3.5"),
        ] {
            assert_eq!(
                rest_symbol_for(market, websocket).unwrap(),
                rest,
                "{market} {websocket}"
            );
        }
    }

    #[test]
    fn a_name_without_its_markets_websocket_form_is_refused() {
        for (market, symbol) in [
            (LseMarketCode::UkStocks, "VOD"),
            (LseMarketCode::UkStocks, ".L"),
            // The suffix's width from the end falls inside the three-byte `€`.
            (LseMarketCode::UkStocks, "VOD€"),
            (LseMarketCode::Forex, "EUR_USD"),
            (LseMarketCode::Crypto, "BTCUSDT"),
            (LseMarketCode::Futures, "SP500"),
            (LseMarketCode::UsOptions, "AAPL"),
        ] {
            assert!(
                matches!(
                    rest_symbol_for(market, symbol),
                    Err(LseError::InvalidInput { .. })
                ),
                "{market} {symbol}"
            );
        }
    }

    #[test]
    fn an_unknown_folder_is_a_typed_error() {
        assert!(matches!(
            "xeur".parse::<LseMarketCode>(),
            Err(LseError::UnknownMarket(folder)) if folder == "xeur"
        ));
    }

    use super::*;

    #[test]
    fn test_quote_asset_pair_shaped_symbols() {
        for (symbol, expected) in [
            ("EUR/USD", "USD"),
            ("BTC/USD", "USD"),
            ("XAU/USD", "USD"),
            ("SPX500/USD", "USD"),
            ("EUR/GBP", "GBP"),
        ] {
            assert_eq!(
                quote_asset(symbol).unwrap(),
                AssetNameExchange::new(expected)
            );
        }
    }

    #[test]
    fn test_quote_asset_venue_suffixes() {
        for (symbol, expected) in [
            ("BP.L", "GBX"),
            ("RY.TO", "CAD"),
            ("7203.T", "JPY"),
            ("0700.HK", "HKD"),
            ("INFY.NS", "INR"),
            ("BHP.AX", "AUD"),
            ("005930.KS", "KRW"),
            ("2330.TW", "TWD"),
        ] {
            assert_eq!(
                quote_asset(symbol).unwrap(),
                AssetNameExchange::new(expected)
            );
        }
    }

    #[test]
    fn test_quote_asset_london_listings_are_pence_not_pounds() {
        // The 100x trap. GBX must be a genuinely distinct name from GBP -- asset names are
        // lowercased internally, so a `GBp`/`GBP` casing distinction would collapse to one asset.
        //
        // Every casing must reach GBX: falling through to the USD default is not a near miss but
        // the full 100x error, since GBX prices are pence and USD/GBP prices are units.
        for symbol in ["BP.L", "bp.l", "BP.l", "bp.L"] {
            let gbx = quote_asset(symbol).unwrap();
            assert_eq!(gbx, AssetNameExchange::new("GBX"), "{symbol}");
            assert_ne!(gbx, AssetNameExchange::new("GBP"), "{symbol}");
            assert_ne!(gbx.name().to_lowercase_smolstr(), "gbp", "{symbol}");
        }
    }

    #[test]
    fn test_quote_asset_venue_suffixes_are_case_insensitive() {
        // The suffix arms are literals, so every venue -- not just `.L` -- would default to USD on
        // a lowercase spelling. Each of these is a currency error, not a cosmetic one.
        for (symbol, expected) in [
            ("ry.to", "CAD"),
            ("7203.t", "JPY"),
            ("0700.hk", "HKD"),
            ("RELIANCE.ns", "INR"),
            ("BHP.ax", "AUD"),
            ("005930.ks", "KRW"),
            ("2330.tw", "TWD"),
        ] {
            assert_eq!(
                quote_asset(symbol).unwrap(),
                AssetNameExchange::new(expected),
                "{symbol} must resolve its venue regardless of case"
            );
        }
    }

    #[test]
    fn test_quote_asset_share_classes_are_not_venues() {
        // `.A` and `.B` are US share classes. A naive `.`-split venue parse maps `BRK.B` to a
        // venue that does not exist; these must fall through to USD.
        for symbol in ["BRK.B", "BF.A", "HEI.A"] {
            assert_eq!(quote_asset(symbol).unwrap(), AssetNameExchange::new("USD"));
        }

        for suffix in NON_VENUE_SUFFIXES {
            assert_eq!(
                quote_asset(&format!("XYZ.{suffix}")).unwrap(),
                AssetNameExchange::new("USD"),
                "{suffix} must not select a quote currency"
            );
        }
    }

    #[test]
    fn test_quote_asset_bare_tickers_default_to_usd() {
        // A Kalshi contract's strike follows its last dot, so the suffix is a number, not a venue.
        for symbol in ["AAPL", "MSFT", "SPY", "ES.F", "ACPI-22-B3.5"] {
            assert_eq!(quote_asset(symbol).unwrap(), AssetNameExchange::new("USD"));
        }
    }

    /// `.EU` covers listings from several European venues and the provider names no currency, so
    /// deriving one would be a guess; every casing is refused.
    #[test]
    fn test_quote_asset_refuses_a_european_listing() {
        for symbol in ["ASML.EU", "asml.eu", "EQNR.Eu"] {
            assert!(
                matches!(
                    quote_asset(symbol),
                    Err(LseError::UnknownQuoteAsset { symbol: refused }) if refused == symbol
                ),
                "{symbol}"
            );
            assert!(underlying(symbol).is_err(), "{symbol}");
        }
    }

    #[test]
    fn test_underlying_retains_the_venue_suffix() {
        // Stripping `.L` would merge the London listing with a same-ticker US listing into one
        // asset on one exchange, despite the two being quoted in different currencies.
        let london = underlying("BP.L").unwrap();
        assert_eq!(london.base, AssetNameExchange::new("BP.L"));
        assert_eq!(london.quote, AssetNameExchange::new("GBX"));

        let us = underlying("BP").unwrap();
        assert_eq!(us.base, AssetNameExchange::new("BP"));
        assert_eq!(us.quote, AssetNameExchange::new("USD"));

        assert_ne!(london.base, us.base);
    }

    #[test]
    fn test_underlying_pair_shaped_symbols() {
        let fx = underlying("EUR/USD").unwrap();
        assert_eq!(fx.base, AssetNameExchange::new("EUR"));
        assert_eq!(fx.quote, AssetNameExchange::new("USD"));

        let cfd = underlying("SPX500/USD").unwrap();
        assert_eq!(cfd.base, AssetNameExchange::new("SPX500"));
        assert_eq!(cfd.quote, AssetNameExchange::new("USD"));
    }

    /// The resolutions the provider itself enumerates when it rejects an invalid `timeframe`:
    ///
    /// ```text
    /// invalid timeframe '7q'; valid: 1s, 5s, 15s, 30s, 1m, 3m, 5m, 15m, 30m, 1h, 4h, 1d, 1w, 1mo
    /// ```
    const PROVIDER_ADVERTISED_TIMEFRAMES: [&str; 14] = [
        "1s", "5s", "15s", "30s", "1m", "3m", "5m", "15m", "30m", "1h", "4h", "1d", "1w", "1mo",
    ];

    #[test]
    fn test_supported_intervals_match_the_providers_own_list() {
        // Pins the mapping to the provider's advertised set in both directions, so neither a new
        // `CandleInterval` variant nor a typo can drift it silently.
        let mapped = CandleInterval::ALL
            .into_iter()
            .filter_map(candle_interval_str)
            .collect::<Vec<_>>();

        assert_eq!(mapped, PROVIDER_ADVERTISED_TIMEFRAMES);
    }

    #[test]
    fn test_month_is_spelled_differently_from_the_shared_enum() {
        // The shared enum follows Binance's kline convention (`1M`); this provider wants `1mo`.
        assert_eq!(candle_interval_str(CandleInterval::Month1), Some("1mo"));
        assert_eq!(CandleInterval::Month1.as_str(), "1M");
    }

    #[test]
    fn test_unserved_resolutions_are_reported_unsupported() {
        for interval in [
            CandleInterval::Hour2,
            CandleInterval::Hour6,
            CandleInterval::Hour8,
            CandleInterval::Hour12,
            CandleInterval::Day3,
        ] {
            assert!(
                !supports_candle_interval(interval),
                "{interval} is not published by this provider"
            );
        }
    }

    #[test]
    fn test_sub_minute_resolutions_are_supported() {
        // These have no Binance kline equivalent and exist in the shared enum largely for this
        // provider, so a regression here would be quiet.
        for interval in [
            CandleInterval::Sec1,
            CandleInterval::Sec5,
            CandleInterval::Sec15,
            CandleInterval::Sec30,
        ] {
            assert!(supports_candle_interval(interval), "{interval}");
        }
    }

    mod market_symbol_reconstruction {
        use super::*;
        use crate::exchange::lse::{
            LseCfd, LseServerCaEquities, LseServerCfd, LseServerCrypto, LseServerEquities,
            LseServerEuEquities, LseServerFutures, LseServerFx, LseServerOptions,
            LseServerUkEquities,
        };
        use crate::subscription::trade::PublicTrades;
        use rust_decimal::Decimal;
        use rust_decimal_macros::dec;
        use rustrade_instrument::instrument::{
            kind::option::{OptionExercise, OptionKind},
            market_data::kind::MarketDataOptionContract,
        };

        /// Build a subscription for `Server` and resolve it to the symbol it would subscribe on.
        ///
        /// The return type is what selects `Identifier<LseMarket>` over the
        /// `Identifier<LseChannel>` impl the same subscription also carries.
        fn market_of<Server>(base: &str, quote: &str, kind: MarketDataInstrumentKind) -> LseMarket
        where
            Server: LseServer,
        {
            let subscription: Subscription<Lse<Server>, MarketDataInstrument, PublicTrades> =
                Subscription::from((Lse::<Server>::default(), base, quote, kind, PublicTrades));

            subscription.id()
        }

        #[test]
        fn pair_shaped_datasets_reconstruct_base_slash_quote() {
            assert_eq!(
                market_of::<LseServerFx>("eur", "usd", MarketDataInstrumentKind::Spot).as_ref(),
                "EUR/USD"
            );
            assert_eq!(
                market_of::<LseServerCrypto>("btc", "usd", MarketDataInstrumentKind::Spot).as_ref(),
                "BTC/USD"
            );
            assert_eq!(
                market_of::<LseServerCfd>("spx500", "usd", MarketDataInstrumentKind::Cfd).as_ref(),
                "SPX500/USD"
            );
        }

        #[test]
        fn bare_shaped_datasets_reconstruct_the_ticker_alone() {
            assert_eq!(
                market_of::<LseServerEquities>("aapl", "usd", MarketDataInstrumentKind::Spot)
                    .as_ref(),
                "AAPL"
            );
        }

        /// The suffix is part of the base asset, and dropping it would subscribe to the US listing
        /// while the engine marks the London one — a different instrument in a different currency.
        #[test]
        fn a_venue_suffix_survives_symbol_reconstruction() {
            assert_eq!(
                market_of::<LseServerUkEquities>("bp.l", "gbx", MarketDataInstrumentKind::Spot)
                    .as_ref(),
                "BP.L"
            );
            assert_eq!(
                market_of::<LseServerEuEquities>("asml.eu", "eur", MarketDataInstrumentKind::Spot)
                    .as_ref(),
                "ASML.EU"
            );
            assert_eq!(
                market_of::<LseServerFutures>("sp500.f", "usd", MarketDataInstrumentKind::Cfd)
                    .as_ref(),
                "SP500.F"
            );
        }

        /// The reconstructed symbol is the instrument-map key a tick is resolved through, so it
        /// must match the casing the provider echoes back rather than the caller's spelling.
        #[test]
        fn reconstruction_uppercases_however_the_instrument_was_registered() {
            assert_eq!(
                market_of::<LseServerFx>("EuR", "uSd", MarketDataInstrumentKind::Spot).as_ref(),
                "EUR/USD"
            );
        }

        /// Reconstruction must invert the split the rest of the integration derives assets with,
        /// or the websocket and the history readers would disagree about what one instrument is
        /// called.
        ///
        /// The shape comes from the dataset's own [`LseServer::SYMBOL_SHAPE`] rather than being
        /// inferred from the symbol. Inferring it is what [`underlying`] already does, so deriving
        /// both halves the same way would make the round trip agree with itself no matter what the
        /// connectors declare — and a connector declaring the wrong shape is precisely the failure
        /// that produces an unsubscribable symbol, since [`market_symbol`] dispatches on the
        /// declaration and not on the string.
        #[test]
        fn reconstruction_inverts_the_underlying_split() {
            fn round_trips<Server>(symbol: &str)
            where
                Server: LseServer,
            {
                let split = underlying(symbol).unwrap();

                let rebuilt = market_symbol(
                    Server::SYMBOL_SHAPE,
                    &AssetNameInternal::new(split.base.name().clone()),
                    &AssetNameInternal::new(split.quote.name().clone()),
                    &MarketDataInstrumentKind::Spot,
                );

                assert_eq!(
                    rebuilt.as_ref(),
                    symbol,
                    "{symbol} does not survive a round trip through {:?}, the shape its dataset \
                     declares",
                    Server::SYMBOL_SHAPE,
                );
            }

            round_trips::<LseServerFx>("EUR/USD");
            round_trips::<LseServerCrypto>("BTC/USD");
            round_trips::<LseServerCfd>("VIX/USD");
            round_trips::<LseServerEquities>("AAPL");
            round_trips::<LseServerUkEquities>("BP.L");
            round_trips::<LseServerCaEquities>("RY.TO");
            round_trips::<LseServerFutures>("SP500.F");
        }

        fn option(kind: OptionKind, strike: Decimal) -> MarketDataInstrumentKind {
            MarketDataInstrumentKind::Option(MarketDataOptionContract {
                kind,
                exercise: OptionExercise::American,
                expiry: "2026-09-30T20:00:00Z".parse().unwrap(),
                strike,
            })
        }

        /// An option contract is spelled from the base asset as its root; the quote plays no part.
        #[test]
        fn an_option_contract_reconstructs_its_osi_symbol() {
            assert_eq!(
                market_of::<LseServerOptions>("spy", "usd", option(OptionKind::Call, dec!(700)))
                    .as_ref(),
                "SPY260930C00700000"
            );
            assert_eq!(
                market_of::<LseServerOptions>("f", "usd", option(OptionKind::Put, dec!(2.67)))
                    .as_ref(),
                "F260930P00002670"
            );
        }

        /// No OSI spelling exists for these, and `Identifier::id` cannot fail. What comes back must
        /// be something the subscriber's OSI guard rejects, and must say why when it is quoted in
        /// that rejection.
        #[test]
        fn an_instrument_with_no_osi_spelling_gets_a_symbol_the_guard_rejects() {
            for kind in [
                MarketDataInstrumentKind::Spot,
                option(OptionKind::Call, dec!(700.1234)),
            ] {
                let market = market_of::<LseServerOptions>("spy", "usd", kind);

                assert_eq!(osi::root(market.as_ref()), None, "{market}");
                assert!(market.as_ref().contains("no OSI symbol"), "{market}");
            }
        }

        /// An exchange-side name is the provider's own symbol, so it is used as given rather than
        /// rebuilt through the dataset's shape.
        #[test]
        fn an_exchange_named_instrument_is_taken_verbatim() {
            assert_eq!(
                market_of_exchange_named("XAU/USD").as_ref(),
                "XAU/USD",
                "a correctly spelled exchange name must pass through untouched",
            );
        }

        /// The one normalisation that still applies, and why: the symbol is the instrument-map key
        /// a tick resolves through, and the provider echoes the uppercase spelling on the tick
        /// whatever the subscribe said. Left alone, a lowercase name would be confirmed and then
        /// tick under a key the map does not hold.
        #[test]
        fn an_exchange_named_instrument_is_uppercased_like_a_reconstructed_one() {
            assert_eq!(market_of_exchange_named("xau/usd").as_ref(), "XAU/USD");
            assert_eq!(market_of_exchange_named("bp.l").as_ref(), "BP.L");
        }

        fn market_of_exchange_named(name_exchange: &str) -> LseMarket {
            let subscription = Subscription {
                exchange: LseCfd::default(),
                instrument: MarketInstrumentData {
                    key: 0_usize,
                    name_exchange: InstrumentNameExchange::new(name_exchange),
                    kind: MarketDataInstrumentKind::Cfd,
                },
                kind: PublicTrades,
            };

            subscription.id()
        }
    }
}
