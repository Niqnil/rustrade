//! Live streaming connector for Databento.
//!
//! Provides real-time market data streaming via [`DatabentoLive`].
//!
//! # Architecture
//!
//! - **One connection per dataset**: Each `DatabentoLive` connects to one dataset (e.g., GLBX.MDP3).
//!   For multiple datasets, create multiple instances.
//! - **Multiple symbols per connection**: Databento recommends consolidating subscriptions within
//!   a dataset. Subscribe to multiple symbols before calling `start()`.
//! - **Symbol resolution**: DBN records contain numeric `instrument_id`. We use `PitSymbolMap` to
//!   resolve these to symbol strings, then map to user-provided instrument keys.
//!
//! # Example
//!
//! ```ignore
//! use rustrade_data::exchange::databento::DatabentoLive;
//! use rustrade_instrument::exchange::ExchangeId;
//! use databento::dbn::Schema;
//! use std::collections::HashMap;
//! use futures::StreamExt;
//!
//! // Map symbols to your instrument keys
//! let instruments: HashMap<String, String> = [
//!     ("ESM5".to_string(), "ES-front".to_string()),
//!     ("NQM5".to_string(), "NQ-front".to_string()),
//! ].into_iter().collect();
//!
//! let mut client = DatabentoLive::from_env(
//!     "GLBX.MDP3",
//!     ExchangeId::DatabentoGlbx,
//!     instruments,
//! ).await?;
//!
//! // Subscribe to symbols (can call multiple times)
//! client.subscribe(&["ESM5", "NQM5"], Schema::Trades).await?;
//!
//! // Start streaming (consumes client)
//! let mut stream = client.start().await?;
//!
//! while let Some(event) = stream.next().await {
//!     match event {
//!         Ok(market_event) => println!("{:?}", market_event),
//!         Err(e) => eprintln!("Error: {}", e),
//!     }
//! }
//! ```

use super::error::{DatabentoError, DatabentoResultExt, connection_closed_error, gateway_error};
use super::transformer::{
    dbn_mbp1_to_orderbook_l1, dbn_ohlcv_to_candle, dbn_trade_to_public_trade,
    ensure_databento_ohlcv_supports, rtype_to_candle_interval,
};
use crate::error::DataError;
use crate::event::{DataKind, MarketEvent};
use crate::subscription::candle::CandleInterval;
use databento::dbn::{ErrorMsg, Mbp1Msg, OhlcvMsg, PitSymbolMap, RecordRef, Schema, TradeMsg};
use databento::live::{ClientBuilder, Subscription, TimeoutConf};
use databento::{ApiKey, LiveClient};
use futures::Stream;
use jiff::Timestamp;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::protocol::network::{
    NetworkOption, NetworkOptions, UnsupportedNetworkOption,
};
use std::collections::HashMap;
use tracing::{debug, trace, warn};

/// Live streaming client for Databento.
///
/// Wraps [`LiveClient`] for real-time market data streaming. Each instance connects
/// to a single dataset but can subscribe to multiple symbols within that dataset.
///
/// # Connection Limits
///
/// - Standard tier: 10 concurrent connections per dataset
/// - Enterprise tier: 50 concurrent connections per dataset
///
/// Consolidate symbol subscriptions within one `DatabentoLive` instance per dataset
/// rather than creating multiple instances for the same dataset.
///
/// # Performance
///
/// The instrument key is cloned for each record. For high-frequency data, use
/// [`Arc<K>`](std::sync::Arc) to avoid per-record heap allocations:
///
/// ```ignore
/// use std::sync::Arc;
///
/// let instruments: HashMap<String, Arc<String>> = [
///     ("ESM5".to_string(), Arc::new("ES-front".to_string())),
/// ].into_iter().collect();
/// ```
#[derive(Debug)]
pub struct DatabentoLive<K> {
    client: LiveClient,
    instruments: HashMap<String, K>,
    exchange: ExchangeId,
}

/// `timeout` rounded up to whole seconds, at most what `time` can hold.
///
/// The `databento` client drops the fraction of a timeout before applying it, which would shorten
/// 2.5 s to 2 s and leave a timeout under a second no time to connect at all.
fn whole_seconds(timeout: std::time::Duration) -> time::Duration {
    let seconds = timeout
        .as_secs()
        .saturating_add(u64::from(timeout.subsec_nanos() > 0));
    time::Duration::seconds(i64::try_from(seconds).unwrap_or(i64::MAX))
}

/// The `databento` client's timeouts with `network`'s connect timeout, if it sets one.
///
/// # Errors
/// [`UnsupportedNetworkOption`] for any other option set: the client dials the gateway itself.
fn timeouts(network: &NetworkOptions) -> Result<TimeoutConf, UnsupportedNetworkOption> {
    network.ensure_supported(
        &[NetworkOption::ConnectTimeout],
        "Databento live connection",
    )?;
    let defaults = TimeoutConf::default();
    Ok(match network.connect_timeout() {
        Some(timeout) => TimeoutConf {
            connect: Some(whole_seconds(timeout)),
            ..defaults
        },
        None => defaults,
    })
}

impl<K> DatabentoLive<K> {
    /// Create a new live client using API key from environment.
    ///
    /// Reads `DATABENTO_API_KEY` from environment variables.
    ///
    /// # Arguments
    ///
    /// * `dataset` - Databento dataset identifier (e.g., "GLBX.MDP3", "XNAS.ITCH")
    /// * `exchange` - ExchangeId to tag events with (should match dataset)
    /// * `instruments` - Map from Databento symbol strings to user's instrument keys
    ///
    /// # Errors
    ///
    /// Returns error if `DATABENTO_API_KEY` is not set or client construction fails.
    pub async fn from_env(
        dataset: &str,
        exchange: ExchangeId,
        instruments: HashMap<String, K>,
    ) -> Result<Self, DataError> {
        Self::from_env_with(dataset, exchange, instruments, NetworkOptions::default()).await
    }

    /// [`from_env`](Self::from_env), making its connections as `network` says: see
    /// [`new_with`](Self::new_with) for the options it takes.
    ///
    /// # Errors
    ///
    /// Returns error if `DATABENTO_API_KEY` is not set, or as [`new_with`](Self::new_with).
    pub async fn from_env_with(
        dataset: &str,
        exchange: ExchangeId,
        instruments: HashMap<String, K>,
        network: NetworkOptions,
    ) -> Result<Self, DataError> {
        debug!(dataset, "Creating Databento live client from env");
        let builder = LiveClient::builder()
            .key_from_env()
            .with_context("reading API key from env")?
            .dataset(dataset);
        Self::build(builder, &network, exchange, instruments).await
    }

    /// Create a new live client with an explicit API key.
    ///
    /// # Errors
    ///
    /// Returns error if client construction fails.
    pub async fn new(
        api_key: &str,
        dataset: &str,
        exchange: ExchangeId,
        instruments: HashMap<String, K>,
    ) -> Result<Self, DataError> {
        Self::new_with(
            api_key,
            dataset,
            exchange,
            instruments,
            NetworkOptions::default(),
        )
        .await
    }

    /// [`new`](Self::new), making its connections as `network` says.
    ///
    /// Only the connect timeout can be set. It bounds resolving the gateway's host and the TCP
    /// connect, in place of the `databento` client's own 10 seconds, on this connection and on
    /// one the client reopens; the authentication that follows keeps its separate 30 seconds. The
    /// client counts whole seconds, so the timeout is rounded up to the next one. A connect that
    /// times out is a [`DataError::Databento`] of kind
    /// [`Network`](super::DatabentoErrorKind::Network).
    ///
    /// A local address and a TLS configuration are refused: the `databento` client opens its own
    /// plain TCP connection and offers no way to set either.
    ///
    /// # Errors
    ///
    /// - [`DataError::UnsupportedNetworkOption`] if `network` sets a local address or a TLS
    ///   configuration; nothing is connected.
    /// - [`DataError::Databento`] if client construction fails.
    pub async fn new_with(
        api_key: &str,
        dataset: &str,
        exchange: ExchangeId,
        instruments: HashMap<String, K>,
        network: NetworkOptions,
    ) -> Result<Self, DataError> {
        debug!(dataset, "Creating Databento live client");
        let builder = LiveClient::builder()
            .key(api_key)
            .with_context("setting API key")?
            .dataset(dataset);
        Self::build(builder, &network, exchange, instruments).await
    }

    /// Connect and authenticate the client `builder` describes, as `network` says.
    async fn build(
        builder: ClientBuilder<ApiKey, String>,
        network: &NetworkOptions,
        exchange: ExchangeId,
        instruments: HashMap<String, K>,
    ) -> Result<Self, DataError> {
        let client = builder
            .timeout_conf(timeouts(network)?)
            .build()
            .await
            .with_context("building live client")?;

        Ok(Self {
            client,
            instruments,
            exchange,
        })
    }

    /// Subscribe to symbols with a specific schema.
    ///
    /// Can be called multiple times before `start()` to add more subscriptions.
    /// All subscriptions are multiplexed over the same connection.
    ///
    /// # Arguments
    ///
    /// * `symbols` - Symbol identifiers (e.g., `["ESM5", "NQM5"]`)
    /// * `schema` - Data schema to subscribe to (e.g., `Schema::Trades`, `Schema::Mbp1`)
    ///
    /// # OHLCV note
    ///
    /// This is the low-level escape hatch: it subscribes to any `Schema` as-is and
    /// performs **no** interval validation. Subscribing to an OHLCV schema here
    /// (e.g. `Schema::Ohlcv1H`/`Schema::Ohlcv1D`) bypasses the `Sec1`/`Min1`
    /// live-only check in [`subscribe_candles`](Self::subscribe_candles), and any
    /// resulting bars whose `rtype` maps to a [`CandleInterval`] will be emitted as
    /// `DataKind::Candle`. Prefer [`subscribe_candles`](Self::subscribe_candles) for
    /// candles unless you deliberately want that lower-level behaviour.
    ///
    /// # Errors
    ///
    /// Returns error if subscription request fails.
    pub async fn subscribe(&mut self, symbols: &[&str], schema: Schema) -> Result<(), DataError> {
        debug!(?symbols, ?schema, "Subscribing to Databento live feed");

        let subscription = Subscription::builder()
            .symbols(symbols)
            .schema(schema)
            .build();

        self.client
            .subscribe(subscription)
            .await
            .with_context("subscribing to live feed")?;

        Ok(())
    }

    /// Subscribe to OHLCV candles for `symbols` at the given interval.
    ///
    /// Validates the interval and maps it to the Databento OHLCV schema before
    /// subscribing. The resulting stream emits [`DataKind::Candle`] events whose
    /// interval is derived per-record from each bar's `rtype`, so a single
    /// connection may safely carry multiple OHLCV intervals.
    ///
    /// # Live interval scope
    ///
    /// Only `Sec1`/`Min1` are accepted live. Databento's live gateway does not
    /// reliably stream the larger `Hour1`/`Day1` bars, so those are
    /// **historical-only** here — use [`DatabentoHistorical::fetch_candles`].
    /// They are rejected at subscribe time (observable failure) rather than
    /// yielding a silently empty stream.
    ///
    /// [`DatabentoHistorical::fetch_candles`]: super::historical::DatabentoHistorical::fetch_candles
    ///
    /// # Errors
    ///
    /// Returns [`DataError::UnsupportedInterval`] for any interval other than
    /// `Sec1`/`Min1`, or [`DataError::Databento`] if the subscription request fails.
    pub async fn subscribe_candles(
        &mut self,
        symbols: &[&str],
        interval: CandleInterval,
    ) -> Result<(), DataError> {
        let schema = ensure_databento_live_ohlcv_supports(self.exchange, interval)?;
        self.subscribe(symbols, schema).await
    }

    /// Returns a reference to the underlying client for advanced use cases.
    pub fn client(&self) -> &LiveClient {
        &self.client
    }

    /// Returns a mutable reference to the underlying client.
    pub fn client_mut(&mut self) -> &mut LiveClient {
        &mut self.client
    }
}

impl<K: Clone + Send + 'static> DatabentoLive<K> {
    /// Start streaming and return an owned stream of market events.
    ///
    /// Consumes `self` because `LiveClient` requires mutable access for polling.
    /// The stream will emit events until the connection closes or an error occurs.
    ///
    /// # Returns
    ///
    /// A stream of `MarketEvent<K, DataKind>` where `DataKind` is one of `Trade`,
    /// `OrderBookL1`, or `Candle` depending on the subscribed schema(s).
    ///
    /// Records for symbols not in the `instruments` map are skipped with a warning.
    ///
    /// # Errors
    ///
    /// Returns error if starting the stream fails.
    ///
    /// Stream items may also be errors:
    /// - An error receiving from the gateway is the stream's last item:
    ///   [`Network`](super::DatabentoErrorKind::Network) for a failed connection or missed
    ///   heartbeats, [`Decode`](super::DatabentoErrorKind::Decode) for a record that cannot be read,
    ///   which the decoder does not move past. To continue, connect a new client.
    /// - So is a gateway that closes the connection, also
    ///   [`Network`](super::DatabentoErrorKind::Network). A live stream has no other end, so it
    ///   never ends without an error item.
    /// - An error the gateway reports, such as a refused subscription, is an error item with the
    ///   kind that matches its code, and the stream goes on. The gateway may then close the
    ///   connection.
    /// - A candle that cannot be converted is an error item, and the stream goes on.
    pub async fn start(
        mut self,
    ) -> Result<impl Stream<Item = Result<MarketEvent<K, DataKind>, DataError>>, DataError> {
        debug!("Starting Databento live stream");

        self.client
            .start()
            .await
            .with_context("starting live stream")?;

        // `None` once receiving has failed, which ends the stream.
        let stream = futures::stream::unfold(
            Some(StreamState {
                client: self.client,
                symbol_map: PitSymbolMap::new(),
                instruments: self.instruments,
                exchange: self.exchange,
            }),
            |state| async move {
                let mut state = state?;
                loop {
                    let record = match state.client.next_record().await {
                        Ok(Some(rec)) => rec,
                        // The client reports a closed connection as the end of the data, but
                        // a live session has no end of its own.
                        Ok(None) => return Some((Err(connection_closed_error()), None)),
                        Err(e) => {
                            let err = DatabentoError::new("receiving record", e);
                            return Some((Err(err.into()), None));
                        }
                    };

                    // Update symbol map with every record (InstrumentDefMsg populates mappings)
                    if let Err(e) = state.symbol_map.on_record(record) {
                        warn!(error = %e, "Failed to update symbol map");
                    }

                    // Try to convert to market event
                    if let Some(result) = process_record(
                        record,
                        &state.symbol_map,
                        &state.instruments,
                        state.exchange,
                    ) {
                        return Some((result, Some(state)));
                    }

                    // Record type not handled or symbol not in instruments map, continue polling
                }
            },
        );

        Ok(stream)
    }
}

struct StreamState<K> {
    client: LiveClient,
    symbol_map: PitSymbolMap,
    instruments: HashMap<String, K>,
    exchange: ExchangeId,
}

/// Process a DBN record into a MarketEvent if applicable.
///
/// Returns `None` for record types we don't handle (e.g., InstrumentDefMsg, SymbolMappingMsg)
/// or for symbols not in the instruments map, and an error for one the gateway reports.
fn process_record<K: Clone>(
    record: RecordRef<'_>,
    symbol_map: &PitSymbolMap,
    instruments: &HashMap<String, K>,
    exchange: ExchangeId,
) -> Option<Result<MarketEvent<K, DataKind>, DataError>> {
    if let Some(error) = record.get::<ErrorMsg>() {
        return Some(Err(gateway_error(error)));
    }

    // Try TradeMsg first
    if let Some(trade) = record.get::<TradeMsg>() {
        // Resolve symbol from instrument_id via PitSymbolMap
        let symbol = symbol_map.get(trade.hd.instrument_id)?;

        let instrument = match instruments.get(symbol) {
            Some(key) => key.clone(),
            None => {
                trace!(%symbol, "Skipping trade for unknown symbol");
                return None;
            }
        };

        match dbn_trade_to_public_trade(trade) {
            Ok((time_exchange, public_trade)) => {
                return Some(Ok(MarketEvent {
                    time_exchange,
                    time_received: Timestamp::now(),
                    exchange,
                    instrument,
                    kind: DataKind::Trade(public_trade),
                }));
            }
            Err(e) => {
                // A record has exactly one rtype; no need to try Mbp1Msg.
                debug!(error = %e, %symbol, "Skipping invalid trade record");
                return None;
            }
        }
    }

    // Try Mbp1Msg for quotes/L1
    if let Some(mbp1) = record.get::<Mbp1Msg>() {
        let symbol = symbol_map.get(mbp1.hd.instrument_id)?;

        let instrument = match instruments.get(symbol) {
            Some(key) => key.clone(),
            None => {
                trace!(%symbol, "Skipping quote for unknown symbol");
                return None;
            }
        };

        match dbn_mbp1_to_orderbook_l1(mbp1) {
            Ok((time_exchange, l1)) => {
                return Some(Ok(MarketEvent {
                    time_exchange,
                    time_received: Timestamp::now(),
                    exchange,
                    instrument,
                    kind: DataKind::OrderBookL1(l1),
                }));
            }
            Err(e) => {
                debug!(error = %e, %symbol, "Skipping invalid quote record");
                return None;
            }
        }
    }

    // Try OhlcvMsg for candles
    if let Some(ohlcv) = record.get::<OhlcvMsg>() {
        // Derive the interval from this record's own rtype: one connection may
        // interleave multiple OHLCV schemas. `None` => an rtype with no
        // CandleInterval (ohlcv-eod / ohlcv-deprecated); skip it observably
        // rather than crashing the stream (a caller can subscribe ohlcv-eod).
        let interval = match rtype_to_candle_interval(ohlcv.hd.rtype) {
            Some(interval) => interval,
            None => {
                debug!(
                    rtype = ohlcv.hd.rtype,
                    "Skipping OHLCV record with no CandleInterval (eod/deprecated)"
                );
                return None;
            }
        };

        let symbol = symbol_map.get(ohlcv.hd.instrument_id)?;

        let instrument = match instruments.get(symbol) {
            Some(key) => key.clone(),
            None => {
                trace!(%symbol, "Skipping candle for unknown symbol");
                return None;
            }
        };

        // Native OHLCV bars are always final/closed, so every record yields a
        // candle. Conversion only fails on timestamp/close_time overflow, which
        // the close_time contract requires be surfaced, never skipped.
        return Some(
            dbn_ohlcv_to_candle(ohlcv, interval).map(|(time_exchange, candle)| MarketEvent {
                time_exchange,
                time_received: Timestamp::now(),
                exchange,
                instrument,
                kind: DataKind::Candle(candle),
            }),
        );
    }

    // Other record types (InstrumentDefMsg, etc.) are silently skipped
    None
}

/// Validate and map a candle interval for the **live** feed (`Sec1`/`Min1` only).
///
/// First rejects the intervals Databento serves on no OHLCV path (via
/// [`ensure_databento_ohlcv_supports`]), then additionally rejects `Hour1`/`Day1`:
/// those are valid Databento schemas but are not reliably emitted by the live
/// gateway, so they are historical-only here. Widening this is an additive
/// change if a live key later confirms the larger bars stream.
fn ensure_databento_live_ohlcv_supports(
    exchange: ExchangeId,
    interval: CandleInterval,
) -> Result<Schema, DataError> {
    let schema = ensure_databento_ohlcv_supports(exchange, interval)?;
    match interval {
        CandleInterval::Sec1 | CandleInterval::Min1 => Ok(schema),
        _ => Err(DataError::UnsupportedInterval { exchange, interval }),
    }
}

#[cfg(test)]
// Test code may unwrap freely since panics indicate test failure
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::DatabentoErrorKind;
    use super::*;
    use databento::dbn::{ErrorCode, Metadata, SType, encode::dbn::MetadataEncoder};
    use futures::StreamExt;
    use std::{
        net::{IpAddr, Ipv4Addr},
        time::Duration,
    };
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        task::JoinHandle,
    };

    fn test_key() -> String {
        format!("db-{}", "x".repeat(29))
    }

    #[test]
    fn the_connect_timeout_replaces_the_clients_and_leaves_the_authentications() {
        let network = NetworkOptions::default().with_connect_timeout(Duration::from_millis(2_500));

        let conf = timeouts(&network).unwrap();

        assert_eq!(conf.connect, Some(time::Duration::seconds(3)));
        assert_eq!(conf.auth, TimeoutConf::default().auth);
    }

    #[test]
    fn a_connect_timeout_is_rounded_up_to_whole_seconds() {
        for (timeout, seconds) in [
            (Duration::ZERO, 0),
            (Duration::from_nanos(1), 1),
            (Duration::from_millis(500), 1),
            (Duration::from_secs(1), 1),
            (Duration::from_millis(1_001), 2),
        ] {
            assert_eq!(
                whole_seconds(timeout),
                time::Duration::seconds(seconds),
                "{timeout:?}"
            );
        }
    }

    #[test]
    fn with_no_option_set_the_clients_timeouts_stay() {
        assert_eq!(
            timeouts(&NetworkOptions::default()).unwrap(),
            TimeoutConf::default()
        );
    }

    #[test]
    fn a_connect_timeout_past_what_the_client_can_hold_is_capped() {
        let network = NetworkOptions::default().with_connect_timeout(Duration::MAX);

        assert_eq!(
            timeouts(&network).unwrap().connect,
            Some(time::Duration::seconds(i64::MAX))
        );
    }

    #[tokio::test]
    async fn a_local_address_is_refused_before_connecting() {
        let network = NetworkOptions::default().with_local_address(IpAddr::V4(Ipv4Addr::LOCALHOST));
        // The gateway's host is named after the dataset. A label past DNS's 63 bytes never
        // resolves, so a client that did not refuse would fail here, not reach the venue.
        let unresolvable = "x".repeat(64);

        let error = DatabentoLive::<String>::new_with(
            &test_key(),
            &unresolvable,
            ExchangeId::DatabentoGlbx,
            HashMap::new(),
            network,
        )
        .await
        .unwrap_err();

        assert_eq!(
            error,
            DataError::UnsupportedNetworkOption {
                connection: "Databento live connection".to_owned(),
                option: NetworkOption::LocalAddress,
            }
        );
    }

    /// Connects to a gateway that closes the connection after `answers`, sending each once the
    /// client's lines before it have been read (one per answer but the first), and returns the
    /// client with what is left of the gateway.
    async fn connect_to_gateway(
        answers: Vec<Vec<u8>>,
    ) -> (Result<DatabentoLive<String>, DataError>, JoinHandle<()>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let gateway = tokio::spawn(async move {
            let mut socket = BufReader::new(listener.accept().await.unwrap().0);
            for (index, answer) in answers.into_iter().enumerate() {
                if index > 0 {
                    socket.read_line(&mut String::new()).await.unwrap();
                }
                socket.write_all(&answer).await.unwrap();
            }
        });
        let builder = LiveClient::builder()
            .key(test_key())
            .unwrap()
            .dataset("GLBX.MDP3")
            .addr(address)
            .await
            .unwrap();
        let live = DatabentoLive::build(
            builder,
            &NetworkOptions::default(),
            ExchangeId::DatabentoGlbx,
            HashMap::new(),
        )
        .await;
        (live, gateway)
    }

    const CHALLENGE: &[u8] = b"lsg_version=0.0.0\ncram=challenge\n";

    fn databento_kind(error: &DataError) -> &DatabentoErrorKind {
        match error {
            DataError::Databento { kind, .. } => kind,
            other => panic!("expected DataError::Databento, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_gateway_that_closes_during_the_login_is_a_network_error() {
        for (case, answers) in [
            ("before the challenge", vec![]),
            ("after the key", vec![CHALLENGE.to_vec(), Vec::new()]),
        ] {
            let (live, gateway) = connect_to_gateway(answers).await;

            let error = live.unwrap_err();

            assert_eq!(
                databento_kind(&error),
                &DatabentoErrorKind::Network,
                "{case}: {error}"
            );
            gateway.await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_key_the_gateway_rejects_is_an_authentication_error() {
        let rejection = b"success=0|error=User authentication failed\n".to_vec();
        let (live, gateway) = connect_to_gateway(vec![CHALLENGE.to_vec(), rejection]).await;

        let error = live.unwrap_err();

        assert_eq!(databento_kind(&error), &DatabentoErrorKind::Authentication);
        gateway.await.unwrap();
    }

    /// The items of a live stream whose gateway sends `records` after its header, then closes the
    /// connection. At most 5: a stream that went on after an error could repeat it without end.
    async fn live_session(
        records: &[u8],
    ) -> (
        Vec<Result<MarketEvent<String, DataKind>, DataError>>,
        JoinHandle<()>,
    ) {
        let metadata = Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(None)
            .start(0)
            .stype_in(None)
            .stype_out(SType::InstrumentId)
            .build();
        let mut session = Vec::new();
        MetadataEncoder::new(&mut session)
            .encode(&metadata)
            .unwrap();
        session.extend_from_slice(records);
        let (live, gateway) = connect_to_gateway(vec![
            CHALLENGE.to_vec(),
            b"success=1|session_id=1\n".to_vec(),
            session,
        ])
        .await;
        let stream = live.unwrap().start().await.unwrap();
        (stream.take(5).collect().await, gateway)
    }

    #[tokio::test]
    async fn a_connection_the_gateway_closes_is_a_network_error_and_ends_the_stream() {
        let (items, gateway) = live_session(&[]).await;

        let [Err(error)] = items.as_slice() else {
            panic!("expected one error, got {items:?}");
        };
        assert_eq!(databento_kind(error), &DatabentoErrorKind::Network);
        assert!(
            error.to_string().contains("closed the connection"),
            "{error}"
        );
        gateway.await.unwrap();
    }

    #[tokio::test]
    async fn an_error_the_gateway_reports_is_an_item_and_the_stream_goes_on() {
        let refused = ErrorMsg::new(
            0,
            Some(ErrorCode::InvalidSubscription),
            "no such schema",
            true,
        );
        let unresolved = ErrorMsg::new(
            0,
            Some(ErrorCode::SymbolResolutionFailed),
            "unknown ESX",
            true,
        );
        let records = [refused.as_ref(), unresolved.as_ref()].concat();
        let (items, gateway) = live_session(&records).await;

        let [Err(first), Err(second), Err(closed)] = items.as_slice() else {
            panic!("expected three errors, got {items:?}");
        };
        assert_eq!(databento_kind(first), &DatabentoErrorKind::Api);
        assert!(first.to_string().contains("no such schema"), "{first}");
        assert!(second.to_string().contains("unknown ESX"), "{second}");
        assert_eq!(databento_kind(closed), &DatabentoErrorKind::Network);
        gateway.await.unwrap();
    }

    #[tokio::test]
    async fn a_live_record_that_does_not_decode_is_a_decode_error_and_ends_the_stream() {
        // A record header whose length field, zero, is shorter than the header itself.
        let (items, gateway) = live_session(&[0; 64]).await;

        let [Err(error)] = items.as_slice() else {
            panic!("expected one error, got {items:?}");
        };
        assert_eq!(databento_kind(error), &DatabentoErrorKind::Decode);
        gateway.await.unwrap();
    }

    /// The connected client holds the timeout rounded up to whole seconds, which it reopens with.
    /// The stored value is what shows the rounding: a loopback connect can finish even under the
    /// zero timeout that the client would otherwise make of 500 ms.
    #[tokio::test]
    async fn the_connected_client_keeps_the_connect_timeout() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let gateway = tokio::spawn(async move {
            let mut socket = BufReader::new(listener.accept().await.unwrap().0);
            socket
                .write_all(b"lsg_version=0.0.0\ncram=challenge\n")
                .await
                .unwrap();
            let mut auth = String::new();
            socket.read_line(&mut auth).await.unwrap();
            socket.write_all(b"success=1|session_id=1\n").await.unwrap();
            socket
        });
        let network = NetworkOptions::default().with_connect_timeout(Duration::from_millis(500));
        let builder = LiveClient::builder()
            .key(test_key())
            .unwrap()
            .dataset("GLBX.MDP3")
            .addr(address)
            .await
            .unwrap();

        let live = DatabentoLive::<String>::build(
            builder,
            &network,
            ExchangeId::DatabentoGlbx,
            HashMap::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            live.client().timeout_conf().connect,
            Some(time::Duration::seconds(1))
        );
        drop(gateway.await.unwrap());
    }

    #[test]
    fn live_ohlcv_accepts_only_sec1_and_min1() {
        let ex = ExchangeId::DatabentoGlbx;
        assert_eq!(
            ensure_databento_live_ohlcv_supports(ex, CandleInterval::Sec1).unwrap(),
            Schema::Ohlcv1S
        );
        assert_eq!(
            ensure_databento_live_ohlcv_supports(ex, CandleInterval::Min1).unwrap(),
            Schema::Ohlcv1M
        );

        // 1h/1d are valid Databento schemas but historical-only on the live feed:
        // rejected observably, not silently subscribed.
        for interval in [CandleInterval::Hour1, CandleInterval::Day1] {
            assert!(
                matches!(
                    ensure_databento_live_ohlcv_supports(ex, interval),
                    Err(DataError::UnsupportedInterval { interval: i, .. }) if i == interval
                ),
                "expected {interval} to be rejected live"
            );
        }

        // A non-native interval is rejected too.
        assert!(ensure_databento_live_ohlcv_supports(ex, CandleInterval::Min5).is_err());
    }
}
