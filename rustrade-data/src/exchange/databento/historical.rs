//! Historical data fetcher for Databento.
//!
//! Provides one-shot historical data queries and DBN file loading via [`DatabentoHistorical`].
//!
//! # Example
//!
//! ```ignore
//! use rustrade_data::exchange::databento::DatabentoHistorical;
//! use databento::historical::timeseries::GetRangeParams;
//!
//! let mut client = DatabentoHistorical::from_env()?;
//!
//! // Fetch trades for ES futures
//! let params = GetRangeParams::builder()
//!     .dataset("GLBX.MDP3")
//!     .symbols("ES.FUT")
//!     .schema(dbn::Schema::Trades)
//!     .date_time_range(start..end)
//!     .build();
//!
//! let trades = client.fetch_trades(&params, ExchangeId::DatabentoGlbx, "ES").await?;
//! ```

use super::dbn_file::DbnFile;
use super::error::{DatabentoError, DatabentoErrorKind, DatabentoResultExt, decode_error};
use super::transformer::{
    dbn_mbp1_to_quote, dbn_ohlcv_to_candle, dbn_trade_to_public_trade,
    ensure_databento_ohlcv_supports,
};
use crate::error::DataError;
use crate::event::MarketEvent;
use crate::exchange::offset_date_time::offset_from_utc;
use crate::subscription::candle::{Candle, CandleInterval};
use crate::subscription::{quote::Quote, trade::PublicTrade};
use databento::HistoricalClient;
use databento::dbn::{self, RType, Schema};
use databento::historical::timeseries::GetRangeParams;
use futures::Stream;
use jiff::Timestamp;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::protocol::network::NetworkOptions;
use std::path::Path;
use tracing::{debug, info};

/// The environment variable [`DatabentoHistorical::from_env`] reads the API key from.
const API_KEY_ENV: &str = "DATABENTO_API_KEY";

/// Historical data fetcher for Databento.
///
/// Wraps [`HistoricalClient`] for fetching historical market data older than 24 hours.
///
/// # ⚠️ A response that is complete but holds cut-short data gives no error
///
/// A download whose connection drops part way is a [`DatabentoErrorKind::Network`] error. But if the
/// server ends its response normally part way through a record or a compressed frame, the
/// `databento` client reports that as the end of the data, and every `fetch_*` method gives the
/// records before it as if they were all.
pub struct DatabentoHistorical {
    client: HistoricalClient,
    /// Kept so [`with_network`](Self::with_network) can build the client again: the SDK client
    /// does not hand its key back. Left out of `Debug`.
    key: String,
    /// The Historical API base URL in place of the SDK's gateway, set only by tests.
    base_url: Option<reqwest::Url>,
}

impl std::fmt::Debug for DatabentoHistorical {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The SDK client's own `Debug` shows only the key's last characters.
        f.debug_struct("DatabentoHistorical")
            .field("client", &self.client)
            .finish_non_exhaustive()
    }
}

impl DatabentoHistorical {
    /// Create a new historical client using API key from environment.
    ///
    /// Reads `DATABENTO_API_KEY` from environment variables.
    ///
    /// # Errors
    ///
    /// Returns error if `DATABENTO_API_KEY` is not set or client construction fails.
    pub fn from_env() -> Result<Self, DataError> {
        debug!("Creating Databento historical client from env");
        let key = std::env::var(API_KEY_ENV).map_err(|e| DataError::Databento {
            kind: DatabentoErrorKind::Authentication,
            context: "reading API key from env".to_owned(),
            message: format!("{API_KEY_ENV}: {e}"),
        })?;
        Self::build(key, None, &NetworkOptions::default())
    }

    /// Create a new historical client with an explicit API key.
    ///
    /// # Errors
    ///
    /// Returns error if client construction fails.
    pub fn new(api_key: &str) -> Result<Self, DataError> {
        debug!("Creating Databento historical client");
        Self::build(api_key.to_owned(), None, &NetworkOptions::default())
    }

    /// The same client making its connections as `network` says: from its local address, with
    /// its TLS configuration in place of the default, and bounded by its connect timeout. Every
    /// request goes through the one HTTP client this replaces, so the options hold on all of
    /// them. It follows the environment's proxy variables, so with one set the server sees the
    /// proxy's address (see [`NetworkOptions`] § Proxies). The options replace any set before;
    /// the API key is kept.
    ///
    /// # Errors
    /// [`DataError::Databento`] if the client cannot be built with them.
    pub fn with_network(self, network: NetworkOptions) -> Result<Self, DataError> {
        Self::build(self.key, self.base_url, &network)
    }

    /// The client for `key`, sending every request through an HTTP client that makes its
    /// connections as `network` says.
    fn build(
        key: String,
        base_url: Option<reqwest::Url>,
        network: &NetworkOptions,
    ) -> Result<Self, DataError> {
        let builder = HistoricalClient::builder()
            .key(&key)
            .with_context("setting API key")?
            .http_client_builder(network.apply_to_reqwest(reqwest::Client::builder()));
        let builder = match &base_url {
            Some(url) => builder.base_url(url.clone()),
            None => builder,
        };
        let client = builder.build().with_context("building historical client")?;
        Ok(Self {
            client,
            key,
            base_url,
        })
    }

    /// Fetch historical trades for the given parameters.
    ///
    /// Collects all records into memory before returning. For large queries
    /// (millions of records), consider [`fetch_trades_stream`](Self::fetch_trades_stream)
    /// to process records incrementally.
    ///
    /// # Arguments
    ///
    /// * `params` - Query parameters (dataset, symbols, time range)
    /// * `exchange` - ExchangeId to tag events with (should match dataset)
    /// * `instrument` - Instrument key to tag events with
    ///
    /// # Performance
    ///
    /// The instrument key is cloned for each record. For high-frequency data,
    /// use [`Arc<K>`](std::sync::Arc) to avoid per-record heap allocations:
    ///
    /// ```ignore
    /// let instrument = Arc::new("ES".to_string());
    /// let trades = client.fetch_trades(&params, exchange, instrument).await?;
    /// ```
    ///
    /// # Returns
    ///
    /// Vector of trades converted to [`PublicTrade`] events. Each event's
    /// `time_received` is stamped at decode time on the local machine.
    pub async fn fetch_trades<K: Clone>(
        &mut self,
        params: &GetRangeParams,
        exchange: ExchangeId,
        instrument: K,
    ) -> Result<Vec<MarketEvent<K, PublicTrade>>, DataError> {
        debug!(?params, "Fetching historical trades from Databento");

        let mut decoder = self
            .client
            .timeseries()
            .get_range(params)
            .await
            .with_context("fetching trades")?;

        let mut trades = Vec::with_capacity(4096);

        while let Some(record) = decoder
            .decode_record::<dbn::TradeMsg>()
            .await
            .with_context("decoding trade record")?
        {
            match dbn_trade_to_public_trade(record) {
                Ok((time_exchange, trade)) => {
                    trades.push(MarketEvent {
                        time_exchange,
                        time_received: Timestamp::now(),
                        exchange,
                        instrument: instrument.clone(),
                        kind: trade,
                    });
                }
                Err(e) => {
                    debug!(error = %e, "Skipping invalid trade record");
                }
            }
        }

        info!(count = trades.len(), "Fetched historical trades");
        Ok(trades)
    }

    /// Fetch historical quotes (top-of-book) for the given parameters.
    ///
    /// Uses MBP-1 (Market By Price level 1) schema. Collects all records into
    /// memory before returning. For large queries, consider
    /// [`fetch_quotes_stream`](Self::fetch_quotes_stream).
    ///
    /// # Arguments
    ///
    /// * `params` - Query parameters (dataset, symbols, time range). Schema should be Mbp1.
    /// * `exchange` - ExchangeId to tag events with
    /// * `instrument` - Instrument key to tag events with
    ///
    /// # Performance
    ///
    /// The instrument key is cloned for each record. For high-frequency data,
    /// use [`Arc<K>`](std::sync::Arc) to avoid per-record heap allocations.
    ///
    /// Each event's `time_received` is stamped at decode time on the local machine.
    pub async fn fetch_quotes<K: Clone>(
        &mut self,
        params: &GetRangeParams,
        exchange: ExchangeId,
        instrument: K,
    ) -> Result<Vec<MarketEvent<K, Quote>>, DataError> {
        debug!(?params, "Fetching historical quotes from Databento");

        let mut decoder = self
            .client
            .timeseries()
            .get_range(params)
            .await
            .with_context("fetching quotes")?;

        let mut quotes = Vec::with_capacity(4096);

        while let Some(record) = decoder
            .decode_record::<dbn::Mbp1Msg>()
            .await
            .with_context("decoding quote record")?
        {
            match dbn_mbp1_to_quote(record) {
                Ok((time_exchange, quote)) => {
                    quotes.push(MarketEvent {
                        time_exchange,
                        time_received: Timestamp::now(),
                        exchange,
                        instrument: instrument.clone(),
                        kind: quote,
                    });
                }
                Err(e) => {
                    debug!(error = %e, "Skipping invalid quote record");
                }
            }
        }

        info!(count = quotes.len(), "Fetched historical quotes");
        Ok(quotes)
    }

    /// Fetch historical OHLCV candles for the given parameters.
    ///
    /// Collects all records into memory before returning. For large queries,
    /// consider [`fetch_candles_stream`](Self::fetch_candles_stream).
    ///
    /// # Schema derivation
    ///
    /// The DBN schema is derived **internally** from
    /// [`DatabentoOhlcvParams::interval`] via the crate-internal
    /// `ensure_databento_ohlcv_supports`, so the interval and schema cannot
    /// diverge — the caller never supplies a [`Schema`]. The interval is also
    /// load-bearing for each candle's `close_time`
    /// (see [`Candle::close_time`](crate::subscription::candle::Candle::close_time)).
    ///
    /// # Time range
    ///
    /// [`DatabentoOhlcvParams::time_range`] is `(start, end)` with **inclusive
    /// start and exclusive end**, filtering on the bar's `ts_event` — i.e. the
    /// bar **open** instant, Databento's native OHLCV filter field — not the
    /// normalised `close_time`. (Unlike the Hyperliquid path, no close-time
    /// range-widening/trimming is applied; the range is passed through to
    /// Databento's native open-time filter.)
    ///
    /// # Arguments
    ///
    /// * `params` - Typed OHLCV query parameters (dataset, symbols, range, interval)
    /// * `exchange` - ExchangeId to tag events with (should match dataset)
    /// * `instrument` - Instrument key to tag events with (use `Arc<K>` for efficiency)
    ///
    /// # Errors
    ///
    /// Returns [`DataError::UnsupportedInterval`] if `params.interval` is not one of Databento's
    /// native intervals (`1s`/`1m`/`1h`/`1d`); [`DataError::Databento`] if the request fails, a record fails to decode, a price field carries the
    /// `UNDEF_PRICE` sentinel, or a candle's `close_time` overflows. A conversion failure is
    /// **propagated**, never silently skipped (native OHLCV bars have no skippable-malformed
    /// mode).
    pub async fn fetch_candles<K: Clone>(
        &mut self,
        params: &DatabentoOhlcvParams,
        exchange: ExchangeId,
        instrument: K,
    ) -> Result<Vec<MarketEvent<K, Candle>>, DataError> {
        let schema = ensure_databento_ohlcv_supports(exchange, params.interval)?;
        let get_range = build_ohlcv_get_range(params, schema);

        debug!(?get_range, "Fetching historical candles from Databento");

        let mut decoder = self
            .client
            .timeseries()
            .get_range(&get_range)
            .await
            .with_context("fetching candles")?;

        let mut candles = Vec::with_capacity(4096);

        while let Some(record) = decoder
            .decode_record::<dbn::OhlcvMsg>()
            .await
            .with_context("decoding OHLCV record")?
        {
            assert_ohlcv_rtype_matches(record.hd.rtype, schema)?;
            let (time_exchange, candle) = dbn_ohlcv_to_candle(record, params.interval)?;
            candles.push(MarketEvent {
                time_exchange,
                time_received: Timestamp::now(),
                exchange,
                instrument: instrument.clone(),
                kind: candle,
            });
        }

        info!(count = candles.len(), "Fetched historical candles");
        Ok(candles)
    }

    /// Stream historical OHLCV candles without collecting into memory.
    ///
    /// Unlike [`fetch_candles`](Self::fetch_candles), this returns a stream that
    /// yields records as they're decoded, avoiding memory spikes for large queries.
    ///
    /// See [`fetch_candles`](Self::fetch_candles) for schema-derivation and
    /// time-range semantics.
    ///
    /// # Errors
    ///
    /// Returns [`DataError::UnsupportedInterval`] up front if `params.interval` is unsupported, or
    /// [`DataError::Databento`] if the initial `get_range` request fails. Per-item
    /// errors are yielded as `Err` items: a download cut off part way
    /// ([`DatabentoErrorKind::Network`]) or a DBN decode failure (either is the stream's last
    /// item), an rtype/schema contract violation
    /// (`assert_ohlcv_rtype_matches`; the stream keeps polling but every record is likely to fail
    /// the same way — drop the stream), or a candle conversion failure (an `UNDEF_PRICE` sentinel
    /// or `close_time` overflow — surfaced, never skipped).
    pub async fn fetch_candles_stream<K: Clone + Send + 'static>(
        &mut self,
        params: &DatabentoOhlcvParams,
        exchange: ExchangeId,
        instrument: K,
    ) -> Result<impl Stream<Item = Result<MarketEvent<K, Candle>, DataError>> + use<K>, DataError>
    {
        let schema = ensure_databento_ohlcv_supports(exchange, params.interval)?;
        let get_range = build_ohlcv_get_range(params, schema);

        debug!(?get_range, "Streaming historical candles from Databento");

        let decoder = self
            .client
            .timeseries()
            .get_range(&get_range)
            .await
            .with_context("fetching candles")?;

        // `None` once decoding has failed, which ends the stream.
        Ok(futures::stream::unfold(
            Some(CandleStreamState {
                decoder,
                exchange,
                instrument,
                interval: params.interval,
                schema,
            }),
            |state| async move {
                let mut state = state?;
                match state.decoder.decode_record::<dbn::OhlcvMsg>().await {
                    Ok(Some(record)) => {
                        if let Err(e) = assert_ohlcv_rtype_matches(record.hd.rtype, state.schema) {
                            return Some((Err(e), Some(state)));
                        }
                        let event = dbn_ohlcv_to_candle(record, state.interval).map(
                            |(time_exchange, candle)| MarketEvent {
                                time_exchange,
                                time_received: Timestamp::now(),
                                exchange: state.exchange,
                                instrument: state.instrument.clone(),
                                kind: candle,
                            },
                        );
                        Some((event, Some(state)))
                    }
                    Ok(None) => None,
                    Err(e) => Some((
                        Err(DatabentoError::new("decoding DBN record", e).into()),
                        None,
                    )),
                }
            },
        ))
    }

    /// Stream historical trades without collecting into memory.
    ///
    /// Unlike [`fetch_trades`](Self::fetch_trades), this returns a stream that
    /// yields records as they're decoded, avoiding memory spikes for large queries.
    ///
    /// # Arguments
    ///
    /// * `params` - Query parameters (dataset, symbols, time range)
    /// * `exchange` - ExchangeId to tag events with
    /// * `instrument` - Instrument key to tag events with (use `Arc<K>` for efficiency)
    ///
    /// # Errors
    ///
    /// The outer `Result` returns [`DataError::Databento`] if the initial
    /// `get_range` request fails (e.g. authentication, network, or invalid
    /// params).
    ///
    /// Per-item errors are yielded as `Err` items on the stream: a download
    /// cut off part way ([`DatabentoErrorKind::Network`]) or a DBN decode
    /// failure ([`DatabentoErrorKind::Decode`]). Either is the stream's last
    /// item. Records that successfully decode
    /// but fail conversion to [`PublicTrade`] are logged at `debug` and
    /// skipped silently.
    pub async fn fetch_trades_stream<K: Clone + Send + 'static>(
        &mut self,
        params: &GetRangeParams,
        exchange: ExchangeId,
        instrument: K,
    ) -> Result<
        impl Stream<Item = Result<MarketEvent<K, PublicTrade>, DataError>> + use<K>,
        DataError,
    > {
        debug!(?params, "Streaming historical trades from Databento");

        let decoder = self
            .client
            .timeseries()
            .get_range(params)
            .await
            .with_context("fetching trades")?;

        // `None` once decoding has failed, which ends the stream.
        Ok(futures::stream::unfold(
            Some(TradeStreamState {
                decoder,
                exchange,
                instrument,
            }),
            |state| async move {
                let mut state = state?;
                loop {
                    match state.decoder.decode_record::<dbn::TradeMsg>().await {
                        Ok(Some(record)) => match dbn_trade_to_public_trade(record) {
                            Ok((time_exchange, trade)) => {
                                let event = MarketEvent {
                                    time_exchange,
                                    time_received: Timestamp::now(),
                                    exchange: state.exchange,
                                    instrument: state.instrument.clone(),
                                    kind: trade,
                                };
                                return Some((Ok(event), Some(state)));
                            }
                            Err(e) => {
                                debug!(error = %e, "Skipping invalid trade record");
                                continue;
                            }
                        },
                        Ok(None) => return None,
                        Err(e) => {
                            return Some((
                                Err(DatabentoError::new("decoding DBN record", e).into()),
                                None,
                            ));
                        }
                    }
                }
            },
        ))
    }

    /// Stream historical quotes without collecting into memory.
    ///
    /// Unlike [`fetch_quotes`](Self::fetch_quotes), this returns a stream that
    /// yields records as they're decoded, avoiding memory spikes for large queries.
    ///
    /// # Arguments
    ///
    /// * `params` - Query parameters (dataset, symbols, time range). Schema should be Mbp1.
    /// * `exchange` - ExchangeId to tag events with
    /// * `instrument` - Instrument key to tag events with (use `Arc<K>` for efficiency)
    ///
    /// # Errors
    ///
    /// The outer `Result` returns [`DataError::Databento`] if the initial
    /// `get_range` request fails (e.g. authentication, network, or invalid
    /// params).
    ///
    /// Per-item errors are yielded as `Err` items on the stream: a download
    /// cut off part way ([`DatabentoErrorKind::Network`]) or a DBN decode
    /// failure ([`DatabentoErrorKind::Decode`]). Either is the stream's last
    /// item. Records that successfully decode
    /// but fail conversion to [`Quote`] are logged at `debug` and skipped
    /// silently.
    pub async fn fetch_quotes_stream<K: Clone + Send + 'static>(
        &mut self,
        params: &GetRangeParams,
        exchange: ExchangeId,
        instrument: K,
    ) -> Result<impl Stream<Item = Result<MarketEvent<K, Quote>, DataError>> + use<K>, DataError>
    {
        debug!(?params, "Streaming historical quotes from Databento");

        let decoder = self
            .client
            .timeseries()
            .get_range(params)
            .await
            .with_context("fetching quotes")?;

        // `None` once decoding has failed, which ends the stream.
        Ok(futures::stream::unfold(
            Some(QuoteStreamState {
                decoder,
                exchange,
                instrument,
            }),
            |state| async move {
                let mut state = state?;
                loop {
                    match state.decoder.decode_record::<dbn::Mbp1Msg>().await {
                        Ok(Some(record)) => match dbn_mbp1_to_quote(record) {
                            Ok((time_exchange, quote)) => {
                                let event = MarketEvent {
                                    time_exchange,
                                    time_received: Timestamp::now(),
                                    exchange: state.exchange,
                                    instrument: state.instrument.clone(),
                                    kind: quote,
                                };
                                return Some((Ok(event), Some(state)));
                            }
                            Err(e) => {
                                debug!(error = %e, "Skipping invalid quote record");
                                continue;
                            }
                        },
                        Ok(None) => return None,
                        Err(e) => {
                            return Some((
                                Err(DatabentoError::new("decoding DBN record", e).into()),
                                None,
                            ));
                        }
                    }
                }
            },
        ))
    }

    /// Returns the underlying client for advanced use cases.
    pub fn client(&self) -> &HistoricalClient {
        &self.client
    }

    /// Returns a mutable reference to the underlying client.
    pub fn client_mut(&mut self) -> &mut HistoricalClient {
        &mut self.client
    }
}

/// Typed parameters for a historical OHLCV candle query.
///
/// Deliberately carries **no** [`Schema`]: the schema is derived internally from
/// [`interval`](Self::interval) (via the crate-internal
/// `ensure_databento_ohlcv_supports`), making an interval/schema mismatch
/// unrepresentable by construction. The schema is
/// load-bearing for each candle's `close_time`, so letting a caller supply it
/// independently of the interval would be a footgun.
///
/// All fields use standard and `jiff` types so consumers need not depend on the
/// `databento` or `time` crates to build a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabentoOhlcvParams {
    /// Dataset code (e.g. `"GLBX.MDP3"`, `"XNAS.ITCH"`).
    pub dataset: String,
    /// Symbols to filter for (raw symbology, e.g. `["ESM5", "NQM5"]`).
    pub symbols: Vec<String>,
    /// Query range as `(start, end)` — inclusive start, exclusive end — filtering
    /// on the bar `ts_event` (open). `start` must be strictly before `end`; an
    /// inverted or empty range is not validated here and surfaces as a
    /// [`DataError::Databento`] from the API call. See
    /// [`DatabentoHistorical::fetch_candles`].
    pub time_range: (Timestamp, Timestamp),
    /// Candle interval/resolution. Must be one of Databento's native intervals
    /// (`Sec1`/`Min1`/`Hour1`/`Day1`), else the fetch returns
    /// [`DataError::UnsupportedInterval`].
    pub interval: CandleInterval,
}

/// Build a [`GetRangeParams`] for an OHLCV query from typed params + derived schema.
fn build_ohlcv_get_range(params: &DatabentoOhlcvParams, schema: Schema) -> GetRangeParams {
    let (start, end) = params.time_range;
    let range = (offset_from_utc(start), offset_from_utc(end));
    GetRangeParams::builder()
        // `.dataset()` takes `impl ToString` and stringifies internally, so pass
        // `&str` to avoid an extra `String` allocation from a redundant `.clone()`.
        .dataset(params.dataset.as_str())
        .symbols(params.symbols.clone())
        .schema(schema)
        .date_time_range(range)
        .build()
}

/// Defensive backstop: assert a decoded record's `rtype` maps to the schema we
/// requested.
///
/// Because the schema is derived from the interval ([`ensure_databento_ohlcv_supports`]),
/// this should *always* hold; a mismatch signals a `dbn` API contract violation
/// (not caller error) and is surfaced as [`DataError`], never silently skipped.
fn assert_ohlcv_rtype_matches(rtype: u8, schema: Schema) -> Result<(), DataError> {
    if RType::try_into_schema(u16::from(rtype)) == Some(schema) {
        Ok(())
    } else {
        Err(decode_error(format!(
            "OHLCV record rtype {rtype:#04x} does not map to requested schema {schema:?} (dbn contract violation)"
        )))
    }
}

/// Load trades from a pre-downloaded DBN file.
///
/// Returns an iterator to avoid loading entire file into memory.
/// Useful for backtesting with previously downloaded data. The iterator owns
/// the open file and does not borrow `path`.
///
/// # Arguments
///
/// * `path` - Path to `.dbn` or `.dbn.zst` file. The older DBZ format is not read
/// * `exchange` - ExchangeId to tag events with
/// * `instrument` - Instrument key to tag events with (use `Arc<K>` for efficiency)
///
/// # ⚠️ Caller obligation: the file must contain exactly one instrument
///
/// Every record is tagged with the supplied `instrument`; the per-record
/// `instrument_id` in the DBN header is **not** read. A multi-instrument file
/// therefore decodes silently, with every event attributed to whichever key was
/// passed — wrong prices on the wrong instrument, with no error. Use a
/// single-instrument file, or resolve the header's `instrument_id` yourself as
/// the live path does via `PitSymbolMap`.
///
/// # Errors
///
/// Returns [`DataError::Databento`] if the file cannot be opened or read
/// ([`DatabentoErrorKind::Api`]) or its DBN header is damaged or cut short
/// ([`DatabentoErrorKind::Decode`]).
///
/// The iterator's last item is the same error if the file cannot be read further, ends
/// part way through a record or a compressed frame, or holds a damaged record. A record of
/// another type, such as a symbol mapping in a file saved from a live session, is a
/// [`DatabentoErrorKind::Decode`] item too, and the iterator goes on after it.
///
/// # ⚠️ An uncompressed file cut exactly between two records gives no error
///
/// Nothing in a DBN file says how many records it should hold, so it reads as a complete,
/// shorter file. The same goes for a compressed file of several frames cut between two of
/// them. Check that a download finished before loading it.
pub fn load_trades_from_dbn<K: Clone>(
    path: &Path,
    exchange: ExchangeId,
    instrument: K,
) -> Result<impl Iterator<Item = Result<MarketEvent<K, PublicTrade>, DataError>> + use<K>, DataError>
{
    Ok(DbnTradeIterator {
        file: DbnFile::open(path)?,
        exchange,
        instrument,
    })
}

/// Load quotes from a pre-downloaded DBN file.
///
/// Returns an iterator, like [`load_trades_from_dbn`], that owns the open file
/// and does not borrow `path`.
///
/// # Arguments
///
/// * `path` - Path to `.dbn` or `.dbn.zst` file. The older DBZ format is not read
/// * `exchange` - ExchangeId to tag events with
/// * `instrument` - Instrument key to tag events with (use `Arc<K>` for efficiency)
///
/// # ⚠️ Caller obligation: the file must contain exactly one instrument
///
/// Every record is tagged with the supplied `instrument`; the per-record
/// `instrument_id` in the DBN header is **not** read. A multi-instrument file
/// therefore decodes silently, with every event attributed to whichever key was
/// passed — wrong prices on the wrong instrument, with no error. Use a
/// single-instrument file, or resolve the header's `instrument_id` yourself as
/// the live path does via `PitSymbolMap`.
///
/// # Errors
///
/// Returns [`DataError::Databento`] if the file cannot be opened or read
/// ([`DatabentoErrorKind::Api`]) or its DBN header is damaged or cut short
/// ([`DatabentoErrorKind::Decode`]).
///
/// The iterator's last item is the same error if the file cannot be read further, ends
/// part way through a record or a compressed frame, or holds a damaged record. A record of
/// another type, such as a symbol mapping in a file saved from a live session, is a
/// [`DatabentoErrorKind::Decode`] item too, and the iterator goes on after it.
///
/// # ⚠️ An uncompressed file cut exactly between two records gives no error
///
/// Nothing in a DBN file says how many records it should hold, so it reads as a complete,
/// shorter file. The same goes for a compressed file of several frames cut between two of
/// them. Check that a download finished before loading it.
pub fn load_quotes_from_dbn<K: Clone>(
    path: &Path,
    exchange: ExchangeId,
    instrument: K,
) -> Result<impl Iterator<Item = Result<MarketEvent<K, Quote>, DataError>> + use<K>, DataError> {
    Ok(DbnQuoteIterator {
        file: DbnFile::open(path)?,
        exchange,
        instrument,
    })
}

// Stream state types for async streaming
struct TradeStreamState<K, D> {
    decoder: D,
    exchange: ExchangeId,
    instrument: K,
}

struct CandleStreamState<K, D> {
    decoder: D,
    exchange: ExchangeId,
    instrument: K,
    interval: CandleInterval,
    schema: Schema,
}

struct QuoteStreamState<K, D> {
    decoder: D,
    exchange: ExchangeId,
    instrument: K,
}

struct DbnTradeIterator<K> {
    file: DbnFile,
    exchange: ExchangeId,
    instrument: K,
}

impl<K: Clone> Iterator for DbnTradeIterator<K> {
    type Item = Result<MarketEvent<K, PublicTrade>, DataError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.file.next_record::<dbn::TradeMsg>() {
                Ok(Some(record)) => match dbn_trade_to_public_trade(record) {
                    Ok((time_exchange, trade)) => {
                        return Some(Ok(MarketEvent {
                            time_exchange,
                            time_received: time_exchange,
                            exchange: self.exchange,
                            instrument: self.instrument.clone(),
                            kind: trade,
                        }));
                    }
                    Err(e) => {
                        debug!(error = %e, "Skipping invalid trade record");
                        continue;
                    }
                },
                Ok(None) => return None,
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

struct DbnQuoteIterator<K> {
    file: DbnFile,
    exchange: ExchangeId,
    instrument: K,
}

impl<K: Clone> Iterator for DbnQuoteIterator<K> {
    type Item = Result<MarketEvent<K, Quote>, DataError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.file.next_record::<dbn::Mbp1Msg>() {
                Ok(Some(record)) => match dbn_mbp1_to_quote(record) {
                    Ok((time_exchange, quote)) => {
                        return Some(Ok(MarketEvent {
                            time_exchange,
                            time_received: time_exchange,
                            exchange: self.exchange,
                            instrument: self.instrument.clone(),
                            kind: quote,
                        }));
                    }
                    Err(e) => {
                        debug!(error = %e, "Skipping invalid quote record");
                        continue;
                    }
                },
                Ok(None) => return None,
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use databento::dbn::enums::rtype;

    #[test]
    fn the_dbn_loaders_do_not_borrow_the_path() {
        // Compiles only if the returned iterators outlive the path they were given.
        let (trades, quotes) = {
            let path = std::env::temp_dir().join("rustrade-no-such-file.dbn");
            (
                load_trades_from_dbn(&path, ExchangeId::DatabentoGlbx, "ES"),
                load_quotes_from_dbn(&path, ExchangeId::DatabentoGlbx, "ES"),
            )
        };
        assert!(trades.is_err());
        assert!(quotes.is_err());
    }

    /// The error [`load_trades_from_dbn`] gives for a file holding `contents`, or for no file.
    fn load_error(contents: Option<&[u8]>) -> DataError {
        let dir = tempfile::tempdir().unwrap();
        // The path is part of the message, where this word would mean a network error.
        let path = dir.path().join("network.dbn");
        if let Some(contents) = contents {
            std::fs::write(&path, contents).unwrap();
        }
        load_trades_from_dbn(&path, ExchangeId::DatabentoGlbx, "ES")
            .map(|_| ())
            .unwrap_err()
    }

    #[test]
    fn a_missing_file_is_not_a_network_error() {
        let error = load_error(None);
        assert!(
            matches!(
                &error,
                DataError::Databento {
                    kind: DatabentoErrorKind::Api,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_file_cut_short_is_a_decode_error() {
        // The start of a DBN header that promises 100 more bytes.
        let error = load_error(Some(b"DBN\x03\x64\x00\x00\x00"));
        assert!(
            matches!(
                &error,
                DataError::Databento {
                    kind: DatabentoErrorKind::Decode,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    /// The URL of a server that answers every request with a response that ends before its declared
    /// length, after a valid DBN header.
    async fn server_cutting_downloads_off() -> String {
        use databento::dbn::{Metadata, SType, encode::dbn::Encoder};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        let metadata = Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(Some(Schema::Trades))
            .start(0)
            .stype_in(Some(SType::RawSymbol))
            .stype_out(SType::InstrumentId)
            .build();
        let mut body = Vec::new();
        drop(Encoder::with_zstd(&mut body, &metadata).unwrap());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let mut socket = BufReader::new(listener.accept().await.unwrap().0);
                // Read the whole request: closing with some unread would reset the connection.
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    socket.read_line(&mut line).await.unwrap();
                    let line = line.trim_end().to_ascii_lowercase();
                    if let Some(value) = line.strip_prefix("content-length: ") {
                        length = value.parse().unwrap();
                    }
                    if line.is_empty() {
                        break;
                    }
                }
                socket.read_exact(&mut vec![0; length]).await.unwrap();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n",
                    body.len() + 1_000
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
            }
        });
        url
    }

    #[tokio::test]
    async fn a_download_cut_off_part_way_is_a_network_error() {
        use futures::StreamExt;

        // The context tells a cut-off download from a request that failed, also `Network`.
        fn assert_network<T: std::fmt::Debug>(method: &str, result: Option<Result<T, DataError>>) {
            assert!(
                matches!(
                    &result,
                    Some(Err(DataError::Databento {
                        kind: DatabentoErrorKind::Network,
                        context,
                        ..
                    })) if context.starts_with("decoding")
                ),
                "{method}: {result:?}"
            );
        }

        let url = server_cutting_downloads_off().await;
        let mut client = DatabentoHistorical::build(
            test_key(),
            Some(url.parse().unwrap()),
            &NetworkOptions::default(),
        )
        .unwrap();
        let exchange = ExchangeId::DatabentoGlbx;
        let params = |schema| {
            GetRangeParams::builder()
                .dataset("GLBX.MDP3")
                .symbols("ESM5")
                .schema(schema)
                .date_time_range((
                    time::macros::datetime!(2024-01-01 00:00 UTC),
                    time::macros::datetime!(2024-01-02 00:00 UTC),
                ))
                .build()
        };
        let (trades, quotes) = (params(Schema::Trades), params(Schema::Mbp1));
        let candles = DatabentoOhlcvParams {
            dataset: "GLBX.MDP3".to_owned(),
            symbols: vec!["ESM5".to_owned()],
            time_range: (
                "2024-01-01T00:00:00Z".parse().unwrap(),
                "2024-01-02T00:00:00Z".parse().unwrap(),
            ),
            interval: CandleInterval::Min1,
        };

        let stream = client.fetch_trades_stream(&trades, exchange, "ES").await;
        let mut stream = std::pin::pin!(stream.unwrap());
        assert_network("fetch_trades_stream", stream.next().await);
        assert!(stream.next().await.is_none(), "fetch_trades_stream went on");
        let stream = client.fetch_quotes_stream(&quotes, exchange, "ES").await;
        let mut stream = std::pin::pin!(stream.unwrap());
        assert_network("fetch_quotes_stream", stream.next().await);
        assert!(stream.next().await.is_none(), "fetch_quotes_stream went on");
        let stream = client.fetch_candles_stream(&candles, exchange, "ES").await;
        let mut stream = std::pin::pin!(stream.unwrap());
        assert_network("fetch_candles_stream", stream.next().await);
        assert!(
            stream.next().await.is_none(),
            "fetch_candles_stream went on"
        );

        let all = client.fetch_trades(&trades, exchange, "ES").await;
        assert_network("fetch_trades", Some(all));
        let all = client.fetch_quotes(&quotes, exchange, "ES").await;
        assert_network("fetch_quotes", Some(all));
        let all = client.fetch_candles(&candles, exchange, "ES").await;
        assert_network("fetch_candles", Some(all));
    }

    #[test]
    fn assert_ohlcv_rtype_matches_accepts_match_and_surfaces_mismatch() {
        // Matching rtype/schema pair: Ok.
        assert!(assert_ohlcv_rtype_matches(rtype::OHLCV_1M, Schema::Ohlcv1M).is_ok());
        assert!(assert_ohlcv_rtype_matches(rtype::OHLCV_1D, Schema::Ohlcv1D).is_ok());

        // Mismatch (record 1h vs requested 1m): a dbn contract violation, surfaced
        // as DataError rather than silently skipped.
        assert!(assert_ohlcv_rtype_matches(rtype::OHLCV_1H, Schema::Ohlcv1M).is_err());
        // A non-OHLCV rtype is also rejected.
        assert!(assert_ohlcv_rtype_matches(rtype::MBP_0, Schema::Ohlcv1M).is_err());
    }

    #[test]
    fn build_ohlcv_get_range_threads_schema_and_dataset() {
        let params = DatabentoOhlcvParams {
            dataset: "GLBX.MDP3".to_string(),
            symbols: vec!["ESM5".to_string()],
            time_range: (
                "2024-01-01T00:00:00Z".parse().unwrap(),
                "2024-01-02T00:00:00Z".parse().unwrap(),
            ),
            interval: CandleInterval::Min1,
        };
        let get_range = build_ohlcv_get_range(&params, Schema::Ohlcv1M);
        assert_eq!(get_range.schema, Schema::Ohlcv1M);
        assert_eq!(get_range.dataset, "GLBX.MDP3");
        assert_eq!(
            (
                get_range.date_time_range.start,
                get_range.date_time_range.end
            ),
            (
                time::macros::datetime!(2024-01-01 00:00 UTC),
                time::macros::datetime!(2024-01-02 00:00 UTC)
            )
        );
    }

    /// The Databento client's own conversion from a calendar-time crate's instant panics outside
    /// 1677-2262, so a range there must not reach it: the bounds are converted here instead.
    #[test]
    fn a_time_range_beyond_2262_is_sent() {
        let params = DatabentoOhlcvParams {
            dataset: "GLBX.MDP3".to_string(),
            symbols: vec!["ESM5".to_string()],
            time_range: (
                "2024-01-01T00:00:00Z".parse().unwrap(),
                "2300-01-01T00:00:00Z".parse().unwrap(),
            ),
            interval: CandleInterval::Min1,
        };

        let get_range = build_ohlcv_get_range(&params, Schema::Ohlcv1M);
        assert_eq!(
            get_range.date_time_range.end,
            time::macros::datetime!(2300-01-01 00:00 UTC)
        );
    }

    /// A dummy API key of the length the SDK accepts, built at run time so the source holds
    /// nothing a secret scanner reads as a key.
    fn test_key() -> String {
        format!("db-{}", "x".repeat(29))
    }

    /// The options reach the client every request goes through, and setting them keeps the key
    /// and the base URL.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn requests_connect_from_the_network_options_local_address() {
        use crate::exchange::http::network_test::{LOOPBACK_2, from_loopback_2, peer_of};

        let peer = peer_of(|url| async move {
            let base_url = Some(url.parse().unwrap());
            let client =
                DatabentoHistorical::build(test_key(), base_url, &NetworkOptions::default())
                    .unwrap();
            let mut client = client.with_network(from_loopback_2()).unwrap();
            let _ = client.client.metadata().list_publishers().await;
        })
        .await;

        assert_eq!(peer, LOOPBACK_2);
    }

    #[test]
    fn debug_leaves_the_key_out() {
        let client = DatabentoHistorical::new(&test_key()).unwrap();

        let debug = format!("{client:?}");

        assert!(debug.starts_with("DatabentoHistorical"), "{debug}");
        assert!(!debug.contains(&test_key()), "{debug}");
    }

    #[test]
    fn the_streams_borrow_neither_the_client_nor_the_params() {
        // Compiles only if each stream outlives the client and the params it was made from. The
        // future is never polled, so nothing reaches Databento.
        let streams = async {
            let exchange = ExchangeId::DatabentoGlbx;
            let streams = {
                let mut client = DatabentoHistorical::new("db-test-key")?;
                let time_range = (
                    "2024-01-01T00:00:00Z".parse().unwrap(),
                    "2024-01-02T00:00:00Z".parse().unwrap(),
                );
                let candles = DatabentoOhlcvParams {
                    dataset: "GLBX.MDP3".to_string(),
                    symbols: vec!["ESM5".to_string()],
                    time_range,
                    interval: CandleInterval::Min1,
                };
                let ticks = build_ohlcv_get_range(&candles, Schema::Trades);
                (
                    client
                        .fetch_candles_stream(&candles, exchange, "ES")
                        .await?,
                    client.fetch_trades_stream(&ticks, exchange, "ES").await?,
                    client.fetch_quotes_stream(&ticks, exchange, "ES").await?,
                )
            };
            Ok::<_, DataError>(streams)
        };
        drop(streams);
    }
}
