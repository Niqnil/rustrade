#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    // A public item linking to a private one renders as dead, non-hyperlinked code on docs.rs — the
    // reader is pointed at something they cannot open. Denied rather than warned because these
    // accumulate silently: `cargo doc` is not part of the normal build or the pre-commit gate, so a
    // warning here is one nobody sees. Fix by inlining the fact or linking a public item instead.
    rustdoc::private_intra_doc_links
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

//! # rustrade-data
//! Market data from exchanges and data providers, normalised into one set of types.
//!
//! * **Normalised**: every exchange's messages become the same data models (public trades, quotes,
//!   order books, candles, liquidations), each wrapped in a [`MarketEvent`].
//! * **Live**: public WebSocket streams of tick-by-tick data, set up with
//!   [`StreamBuilder`](streams::builder::StreamBuilder) or
//!   [`DynamicStreams`](streams::builder::dynamic::DynamicStreams) (see the example below and
//!   the crate's examples directory).
//! * **Historical**: some data providers also serve history, for backtests.
//! * **Extensible**: a new exchange implements [`Connector`] for the [`SubscriptionKind`]s it
//!   supports.
//!
//! ## Exchanges and data providers
//! Binance, Bitfinex, BitMEX, Bybit, Coinbase, Gate.io, Kraken and OKX are always available. The
//! other exchanges and the data providers are each behind a Cargo feature, none enabled by
//! default: `alpaca`, `alpha-vantage`, `cboe`, `databento`, `federal-reserve`, `hyperliquid`,
//! `ibkr`, `lse` (`lse-parquet` adds Parquet export decoding), `massive`, `sec-edgar`, `thetadata`
//! and `us-treasury`.
//!
//! Some data providers' terms forbid redistributing the data they serve, whatever this crate's
//! own licence says: Databento, London Strategic Edge, Massive and ThetaData among them, and Alpha
//! Vantage's free terms and Cboe's website terms are non-commercial. Their module docs give the
//! terms; check any other provider's own terms before passing its data on.
//!
//! ## User API
//! - [`StreamBuilder`](streams::builder::StreamBuilder) for initialising [`MarketStream`]s of specific data kinds.
//! - [`DynamicStreams`](streams::builder::dynamic::DynamicStreams) for initialising [`MarketStream`]s of every supported data kind at once.
//! - Define what exchange market data you want to stream using the [`Subscription`] type.
//! - Pass [`Subscription`]s to the [`StreamBuilder::subscribe`](streams::builder::StreamBuilder::subscribe) or [`DynamicStreams::init`](streams::builder::dynamic::DynamicStreams::init) methods.
//! - Each call to the [`StreamBuilder::subscribe`](streams::builder::StreamBuilder::subscribe) (or each batch passed to the [`DynamicStreams::init`](streams::builder::dynamic::DynamicStreams::init))
//!   method opens a new WebSocket connection to the exchange - giving you full control - unless its
//!   subscriber shares one connection among its clones (see [`Subscriber::Transport`]).
//!
//! ## Examples
//! See the [examples](https://github.com/Niqnil/rustrade/tree/main/rustrade-data/examples).
//!
//! ### Multi Exchange Public Trades
//! ```rust,no_run
//! use rustrade_data::{
//!     exchange::{
//!         gateio::spot::GateioSpot,
//!         binance::{futures::BinanceFuturesUsd, spot::BinanceSpot},
//!         coinbase::Coinbase,
//!         okx::Okx,
//!     },
//!     streams::{Streams, reconnect::stream::ReconnectingStream},
//!     subscriber::WebSocketSubscriber,
//!     subscription::trade::PublicTrades,
//! };
//! use rustrade_instrument::instrument::market_data::kind::MarketDataInstrumentKind;
//! use futures::StreamExt;
//! use tracing::warn;
//!
//! #[tokio::main]
//! async fn main() {
//!     // Initialise PublicTrades Streams for various exchanges
//!     // '--> each call to StreamBuilder::subscribe() initialises a separate WebSocket connection
//!
//!     let streams = Streams::<PublicTrades>::builder()
//!         .subscribe(WebSocketSubscriber::default(), [
//!             (BinanceSpot::default(), "btc", "usdt", MarketDataInstrumentKind::Spot, PublicTrades),
//!             (BinanceSpot::default(), "eth", "usdt", MarketDataInstrumentKind::Spot, PublicTrades),
//!         ])
//!         .subscribe(WebSocketSubscriber::default(), [
//!             (BinanceFuturesUsd::default(), "btc", "usdt", MarketDataInstrumentKind::Perpetual, PublicTrades),
//!             (BinanceFuturesUsd::default(), "eth", "usdt", MarketDataInstrumentKind::Perpetual, PublicTrades),
//!         ])
//!         .subscribe(WebSocketSubscriber::default(), [
//!             (Coinbase, "btc", "usd", MarketDataInstrumentKind::Spot, PublicTrades),
//!             (Coinbase, "eth", "usd", MarketDataInstrumentKind::Spot, PublicTrades),
//!         ])
//!         .subscribe(WebSocketSubscriber::default(), [
//!             (GateioSpot::default(), "btc", "usdt", MarketDataInstrumentKind::Spot, PublicTrades),
//!             (GateioSpot::default(), "eth", "usdt", MarketDataInstrumentKind::Spot, PublicTrades),
//!         ])
//!         .subscribe(WebSocketSubscriber::default(), [
//!             (Okx, "btc", "usdt", MarketDataInstrumentKind::Spot, PublicTrades),
//!             (Okx, "eth", "usdt", MarketDataInstrumentKind::Spot, PublicTrades),
//!             (Okx, "btc", "usdt", MarketDataInstrumentKind::Perpetual, PublicTrades),
//!             (Okx, "eth", "usdt", MarketDataInstrumentKind::Perpetual, PublicTrades),
//!        ])
//!         .init()
//!         .await
//!         .unwrap();
//!
//!     // Select and merge every exchange Stream using futures_util::stream::select_all
//!     // Note: use `Streams.select(ExchangeId)` to interact with individual exchange streams!
//!     let mut joined_stream = streams
//!         .select_all()
//!         .with_error_handler(|error| warn!(?error, "MarketStream generated error"));
//!
//!     while let Some(event) = joined_stream.next().await {
//!         println!("{event:?}");
//!     }
//! }
//! ```

// Silence unused_crate_dependencies for dev-dependencies used only in tests
#[cfg(test)]
use tracing_subscriber as _;
// serial_test is only referenced by integration tests under the `massive` feature
// (tests/massive_integration.rs), which compile as separate units.
#[cfg(test)]
use serial_test as _;
// wiremock is referenced by the pagination integration tests under the `massive` feature
// (tests/massive_pagination.rs, a separate compilation unit) and by `exchange::http`'s unit tests,
// which are no longer feature-gated and so reference it in every `cfg(test)` build. This stub is
// therefore redundant today; it is kept alongside its siblings so re-gating those tests cannot
// silently reintroduce the warning.
#[cfg(test)]
use wiremock as _;
// time is only referenced by the integration tests under the `databento`/`ibkr` features
// (tests/databento_integration.rs, tests/ibkr_integration.rs) and by a databento example, which
// compile as separate units.
#[cfg(test)]
use time as _;
// temp_env is only referenced by the in-tree unit tests under the `massive` feature
// (exchange::massive::rest), so it is unused when that feature is off.
#[cfg(test)]
use temp_env as _;
// http is only referenced by the in-tree unit tests under the `ibkr` feature
// (exchange::ibkr::flex), which build synthetic `reqwest::Response`s without a socket.
#[cfg(test)]
use http as _;
// tempfile, sha2 and hex are only referenced by the export-job integration tests under the `lse`
// feature (tests/lse_export.rs), which compiles as a separate unit: tempfile supplies a scratch
// directory for the download/resume cases, and sha2/hex compute the digest the synthetic job
// records carry. (sha2 and hex are also non-dev dependencies under `lse`, so their stubs matter
// only when that feature is off.)
#[cfg(test)]
use {hex as _, sha2 as _, tempfile as _};
// tokio_tungstenite is a dev-dependency, for the tests that speak the server half of a WebSocket
// protocol in-process: the shared-connection actor's unit tests, and the integration tests
// (tests/lse_ws_handshake.rs, tests/alpaca_ws_shared.rs, tests/massive_ws_shared.rs), which compile
// as separate units. The `cfg(test)` gate is load-bearing: it is not a dependency of a non-test
// build, so an unconditional `use` would fail to resolve.
#[cfg(test)]
use tokio_tungstenite as _;

#[cfg(test)]
#[allow(clippy::expect_used)] // Test-only helpers: a failed local setup should panic the test.
pub(crate) mod test_support;

use crate::{
    error::DataError,
    event::MarketEvent,
    exchange::{Connector, PingInterval},
    instrument::InstrumentData,
    subscriber::{Subscribed, Subscriber},
    subscription::{Subscription, SubscriptionKind},
    transformer::ExchangeTransformer,
};
use futures::{SinkExt, Stream, StreamExt};
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    Transformer,
    error::SocketError,
    protocol::{
        StreamParser,
        network::NetworkOptions,
        websocket::{WebSocket, WsError, WsMessage, WsSink, WsStream},
    },
};

use rustrade_integration::stream::ExchangeStream;
use std::{collections::VecDeque, future::Future};
use tokio::sync::mpsc;
use tracing::{debug, error, warn};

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
/// assert_eq!(rustrade_data::VERSION, env!("CARGO_PKG_VERSION"));
/// ```
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// All [`Error`](std::error::Error)s this crate generates.
pub mod error;

/// Defines the generic [`MarketEvent<T>`](MarketEvent) used in every [`MarketStream`].
pub mod event;

// No `///` here: the file carries its own `//!` documentation, and supplying both makes rustdoc
// resolve the file's inner links in this module's scope rather than the child's.
pub mod earnings;

// No `///` here, for the same reason as `earnings`.
pub mod dividends;

/// [`Connector`] implementations for each exchange.
pub mod exchange;

/// High-level API types used for building [`MarketStream`]s from collections
/// of [`Subscription`]s.
pub mod streams;

/// [`Subscriber`], [`SubscriptionMapper`](subscriber::mapper::SubscriptionMapper) and
/// [`SubscriptionValidator`](subscriber::validator::SubscriptionValidator)  traits that define how a
/// [`Connector`] will subscribe to exchange [`MarketStream`]s.
///
/// Standard implementations for subscribing to WebSocket [`MarketStream`]s are included.
pub mod subscriber;

/// Types that communicate the type of each [`MarketStream`] to initialise, and what normalised
/// output type the exchange will be transformed into.
pub mod subscription;

/// [`InstrumentData`] trait for instrument describing data.
pub mod instrument;

/// [`OrderBook`](books::OrderBook) related types, and utilities for initialising and maintaining
/// a collection of sorted local Instrument [`OrderBook`](books::OrderBook)s
pub mod books;

/// Generic [`ExchangeTransformer`] implementations used by [`MarketStream`]s to translate exchange
/// specific types to normalised types.
///
/// A standard [`StatelessTransformer`](transformer::stateless::StatelessTransformer) implementation
/// that works for most `Exchange`-`SubscriptionKind` combinations is included.
///
/// Cases that need custom logic, such as fetching initial [`OrderBooksL2`](subscription::book::OrderBooksL2)
/// and [`OrderBooksL3`](subscription::book::OrderBooksL3) snapshots on startup, may require custom
/// [`ExchangeTransformer`] implementations.
/// For examples, see [`Binance`](exchange::binance::Binance) [`OrderBooksL2`](subscription::book::OrderBooksL2)
/// [`ExchangeTransformer`] implementations for
/// [`spot`](exchange::binance::spot::l2::BinanceSpotOrderBooksL2Transformer) and
/// [`futures_usd`](exchange::binance::futures::l2::BinanceFuturesUsdOrderBooksL2Transformer).
pub mod transformer;

/// Convenient type alias for an [`ExchangeStream`] utilizing a tungstenite [`WebSocket`].
pub type ExchangeWsStream<Parser, Transformer> = ExchangeStream<Parser, WsStream, Transformer>;

/// Defines a generic identification type for the implementor.
pub trait Identifier<T> {
    fn id(&self) -> T;
}

/// [`Stream`] that yields [`Market<Kind>`](MarketEvent) events. The type of [`Market<Kind>`](MarketEvent)
/// depends on the provided [`SubscriptionKind`] of the passed [`Subscription`]s.
pub trait MarketStream<Exchange, Instrument, Kind>
where
    Self: Stream<Item = Result<MarketEvent<Instrument::Key, Kind::Event>, DataError>>
        + Send
        + Sized
        + Unpin,
    Exchange: Connector,
    Instrument: InstrumentData,
    Kind: SubscriptionKind,
{
    /// Connect, subscribe to `subscriptions` and fetch any initial snapshots, returning the stream.
    ///
    /// # Cancellation
    /// [`init_market_stream`](streams::consumer::init_market_stream) drops the returned future
    /// where it waits once the stream's
    /// [`init_timeout`](streams::consumer::MarketStreamOptions::init_timeout) passes. An
    /// implementation must allow that at any `.await`: hold what it opens in the future itself, so
    /// that dropping it closes the connection, and spawn no task until nothing after it can fail.
    fn init<SnapFetcher>(
        subscriber: &Exchange::Subscriber,
        subscriptions: &[Subscription<Exchange, Instrument, Kind>],
    ) -> impl Future<Output = Result<Self, DataError>> + Send
    where
        SnapFetcher: SnapshotFetcher<Exchange, Kind>,
        Subscription<Exchange, Instrument, Kind>:
            Identifier<Exchange::Channel> + Identifier<Exchange::Market>;
}

/// Defines how to fetch market data snapshots for a collection of [`Subscription`]s.
///
/// Useful when a [`MarketStream`] requires an initial snapshot on start-up.
///
/// See examples such as Binance OrderBooksL2: <br>
/// - [`BinanceSpotOrderBooksL2SnapshotFetcher`](exchange::binance::spot::l2::BinanceSpotOrderBooksL2SnapshotFetcher)
/// - [`BinanceFuturesUsdOrderBooksL2SnapshotFetcher`](exchange::binance::futures::l2::BinanceFuturesUsdOrderBooksL2SnapshotFetcher)
///
/// # Bounds and cancellation
/// Fetching runs inside a stream initialisation attempt, so a fetch that never completes stalls the
/// attempt until the stream's
/// [`init_timeout`](streams::consumer::MarketStreamOptions::init_timeout) abandons it. Bound each
/// request (as the Binance fetchers do) so that a slow venue reports its own error first. The
/// returned future may be dropped at any `.await`.
///
/// # Network options
/// `network` is the stream's subscriber's ([`Subscriber::network`]): make every request with
/// them, so a stream's snapshots come from the same local address, over the same TLS
/// configuration, as its socket. The exception is a proxy set in the environment: HTTP requests
/// go through it and the socket does not, so the venue then sees the proxy's address on the
/// requests (see [`NetworkOptions`] § Proxies).
pub trait SnapshotFetcher<Exchange, Kind> {
    fn fetch_snapshots<Instrument>(
        network: &NetworkOptions,
        subscriptions: &[Subscription<Exchange, Instrument, Kind>],
    ) -> impl Future<Output = Result<Vec<MarketEvent<Instrument::Key, Kind::Event>>, SocketError>> + Send
    where
        Exchange: Connector,
        Instrument: InstrumentData,
        Kind: SubscriptionKind,
        Kind::Event: Send,
        Subscription<Exchange, Instrument, Kind>: Identifier<Exchange::Market>;
}

impl<Exchange, Instrument, Kind, Transformer, Parser> MarketStream<Exchange, Instrument, Kind>
    for ExchangeWsStream<Parser, Transformer>
where
    Exchange: Connector + Send + Sync,
    // This initialisation splits and reads a socket of the stream's own, so it serves only a
    // subscriber that hands one out; see `Subscriber::Transport`.
    Exchange::Subscriber: Subscriber<Transport = WebSocket>,
    Instrument: InstrumentData,
    Kind: SubscriptionKind + Send + Sync,
    Transformer: ExchangeTransformer<Exchange, Instrument::Key, Kind> + Send,
    Kind::Event: Send + Sync,
    Parser: StreamParser<Transformer::Input, Message = WsMessage, Error = WsError> + Send,
{
    async fn init<SnapFetcher>(
        subscriber: &Exchange::Subscriber,
        subscriptions: &[Subscription<Exchange, Instrument, Kind>],
    ) -> Result<Self, DataError>
    where
        SnapFetcher: SnapshotFetcher<Exchange, Kind>,
        Subscription<Exchange, Instrument, Kind>:
            Identifier<Exchange::Channel> + Identifier<Exchange::Market>,
    {
        // Connect & subscribe
        let Subscribed {
            transport: websocket,
            map: instrument_map,
            buffered_websocket_events,
        } = subscriber.subscribe(subscriptions).await?;

        // Fetch any required initial MarketEvent snapshots
        let initial_snapshots =
            SnapFetcher::fetch_snapshots(subscriber.network(), subscriptions).await?;

        // Messages the Transformer sends to the exchange (eg/ custom pongs). Queued until the task
        // distributing them is spawned below.
        let (ws_sink_tx, ws_sink_rx) = mpsc::unbounded_channel();

        // Initialise Transformer associated with this Exchange and SubscriptionKind. Before any task
        // is spawned, so an initialisation that fails or is abandoned leaves none running: the
        // ping task would otherwise keep the channel, and with it the distributing task, alive.
        let mut transformer =
            Transformer::init(instrument_map, &initial_snapshots, ws_sink_tx.clone()).await?;

        // Split WebSocket into WsStream & WsSink components
        let (ws_sink, ws_stream) = websocket.split();

        // Spawn task to distribute Transformer messages to the exchange
        tokio::spawn(distribute_messages_to_exchange(
            Exchange::ID,
            ws_sink,
            ws_sink_rx,
        ));

        // Spawn optional task to distribute custom application-level pings to the exchange
        if let Some(ping_interval) = Exchange::ping_interval() {
            tokio::spawn(schedule_pings_to_exchange(
                Exchange::ID,
                ws_sink_tx,
                ping_interval,
            ));
        }

        // Process any buffered active subscription events received during Subscription validation
        let mut processed = process_buffered_events::<Parser, Transformer>(
            &mut transformer,
            buffered_websocket_events,
        );

        // Extend buffered events with any initial snapshot events
        processed.extend(initial_snapshots.into_iter().map(Ok));

        Ok(ExchangeWsStream::new(ws_stream, transformer, processed))
    }
}

/// Implementation of [`SnapshotFetcher`] that does not fetch any initial market data snapshots.
/// Often used for stateless [`MarketStream`]s, such as public trades.
#[derive(Debug)]
pub struct NoInitialSnapshots;

impl<Exchange, Kind> SnapshotFetcher<Exchange, Kind> for NoInitialSnapshots {
    fn fetch_snapshots<Instrument>(
        _: &NetworkOptions,
        _: &[Subscription<Exchange, Instrument, Kind>],
    ) -> impl Future<Output = Result<Vec<MarketEvent<Instrument::Key, Kind::Event>>, SocketError>> + Send
    where
        Exchange: Connector,
        Instrument: InstrumentData,
        Kind: SubscriptionKind,
        Kind::Event: Send,
        Subscription<Exchange, Instrument, Kind>: Identifier<Exchange::Market>,
    {
        std::future::ready(Ok(vec![]))
    }
}

pub fn process_buffered_events<Parser, StreamTransformer>(
    transformer: &mut StreamTransformer,
    events: Vec<Parser::Message>,
) -> VecDeque<Result<StreamTransformer::Output, StreamTransformer::Error>>
where
    Parser: StreamParser<StreamTransformer::Input>,
    StreamTransformer: Transformer,
{
    events
        .into_iter()
        .filter_map(|event| {
            Parser::parse(Ok(event))?
                .inspect_err(|error| {
                    warn!(
                        ?error,
                        "failed to parse message buffered during Subscription validation"
                    )
                })
                .ok()
        })
        .flat_map(|parsed| transformer.transform(parsed))
        .collect()
}

/// Transmit [`WsMessage`]s sent from the [`ExchangeTransformer`] to the exchange via
/// the [`WsSink`].
///
/// **Note:**
/// [`Transformer`] is a synchronous trait, so we use this separate task to handle
/// async WebSocket writes without requiring the transformer to be async.
pub async fn distribute_messages_to_exchange(
    exchange: ExchangeId,
    mut ws_sink: WsSink,
    mut ws_sink_rx: mpsc::UnboundedReceiver<WsMessage>,
) {
    while let Some(message) = ws_sink_rx.recv().await {
        if let Err(error) = ws_sink.send(message).await {
            if rustrade_integration::protocol::websocket::is_websocket_disconnected(&error) {
                break;
            }

            // Log error only if WsMessage failed to send over a connected WebSocket
            error!(
                %exchange,
                %error,
                "failed to send output message to the exchange via WsSink"
            );
        }
    }
}

/// Schedule the sending of custom application-level ping [`WsMessage`]s to the exchange using
/// the provided [`PingInterval`].
///
/// **Notes:**
///  - This is only used for those exchanges that require custom application-level pings.
///  - This is additional to the protocol-level pings already handled by `tokio_tungstenite`.
pub async fn schedule_pings_to_exchange(
    exchange: ExchangeId,
    ws_sink_tx: mpsc::UnboundedSender<WsMessage>,
    PingInterval { mut interval, ping }: PingInterval,
) {
    loop {
        // Wait for next scheduled ping
        interval.tick().await;

        // Construct exchange custom application-level ping payload
        let payload = ping();
        debug!(%exchange, %payload, "sending custom application-level ping to exchange");

        if ws_sink_tx.send(payload).is_err() {
            break;
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::{
        exchange::{
            ExchangeServer,
            bybit::{Bybit, trade::BybitTrade},
        },
        subscriber::WebSocketSubscriber,
        subscription::trade::PublicTrades,
        transformer::stateless::StatelessTransformer,
    };
    use rustrade_instrument::instrument::market_data::{
        MarketDataInstrument, kind::MarketDataInstrumentKind,
    };
    use rustrade_integration::protocol::websocket::WebSocketSerdeParser;
    use std::sync::{Mutex, OnceLock};

    /// Where [`AcknowledgingServer`] listens, set by its one test.
    static ACKNOWLEDGING_URL: OnceLock<String> = OnceLock::new();

    /// A venue that acknowledges a subscription and then sends nothing.
    #[derive(Debug, Default, Clone, Copy)]
    struct AcknowledgingServer;

    impl ExchangeServer for AcknowledgingServer {
        const ID: ExchangeId = ExchangeId::BybitSpot;

        fn websocket_url() -> &'static str {
            ACKNOWLEDGING_URL.get().expect("set by the test")
        }
    }

    /// The options [`RecordingFetcher`] was last given.
    static FETCHED_WITH: Mutex<Option<NetworkOptions>> = Mutex::new(None);

    /// Records the network options it is given, and fetches nothing.
    struct RecordingFetcher;

    impl<Exchange, Kind> SnapshotFetcher<Exchange, Kind> for RecordingFetcher {
        fn fetch_snapshots<Instrument>(
            network: &NetworkOptions,
            _: &[Subscription<Exchange, Instrument, Kind>],
        ) -> impl Future<
            Output = Result<Vec<MarketEvent<Instrument::Key, Kind::Event>>, SocketError>,
        > + Send
        where
            Exchange: Connector,
            Instrument: InstrumentData,
            Kind: SubscriptionKind,
            Kind::Event: Send,
            Subscription<Exchange, Instrument, Kind>: Identifier<Exchange::Market>,
        {
            *FETCHED_WITH.lock().unwrap() = Some(network.clone());
            std::future::ready(Ok(vec![]))
        }
    }

    #[tokio::test]
    async fn a_streams_snapshots_are_fetched_with_its_subscribers_network_options() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        ACKNOWLEDGING_URL.set(url).expect("set once");
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // The subscription, acknowledged; then held open until the client goes.
            websocket.next().await.unwrap().unwrap();
            let acknowledgement = r#"{"success":true,"ret_msg":"subscribe","op":"subscribe"}"#;
            let message = tokio_tungstenite::tungstenite::Message::text(acknowledgement);
            websocket.send(message).await.unwrap();
            while let Some(Ok(_)) = websocket.next().await {}
        });
        let address = std::net::IpAddr::from([127, 0, 0, 1]);
        let subscriber = WebSocketSubscriber::new()
            .with_network(NetworkOptions::default().with_local_address(address));
        let subscription: Subscription<_, MarketDataInstrument, _> = Subscription::from((
            Bybit::<AcknowledgingServer>::default(),
            "btc",
            "usdt",
            MarketDataInstrumentKind::Spot,
            PublicTrades,
        ));

        type Trades<Key> =
            StatelessTransformer<Bybit<AcknowledgingServer>, Key, PublicTrades, BybitTrade>;
        ExchangeWsStream::<
            WebSocketSerdeParser,
            Trades<<MarketDataInstrument as InstrumentData>::Key>,
        >::init::<RecordingFetcher>(&subscriber, &[subscription])
        .await
        .expect("the venue acknowledges the subscription");

        let fetched_with = FETCHED_WITH.lock().unwrap().take();
        assert_eq!(
            fetched_with.expect("a fetch").local_address(),
            Some(address)
        );
    }
}
