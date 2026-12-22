use self::{
    mapper::{SubscriptionMapper, WebSocketSubMapper},
    validator::SubscriptionValidator,
};
use crate::{
    Identifier,
    exchange::Connector,
    instrument::InstrumentData,
    subscription::{Map, Subscription, SubscriptionKind, SubscriptionMeta},
};
use futures::SinkExt;
use rustrade_integration::{
    error::SocketError,
    protocol::{
        network::NetworkOptions,
        websocket::{WebSocket, WsMessage, connect_with},
    },
};
use std::{fmt::Debug, future::Future, time::Duration};
use tracing::debug;

/// [`SubscriptionMapper`] implementations defining how to map a
/// collection of [`Subscription`]s into exchange specific [`SubscriptionMeta`].
pub mod mapper;

/// [`SubscriptionValidator`] implementations defining how to
/// validate actioned [`Subscription`]s were successful.
pub mod validator;

// One connection shared by every stream a subscriber and its clones open; documented in its own
// file.
#[cfg(any(feature = "alpaca", feature = "lse", feature = "massive"))]
pub(crate) mod shared;

/// The market stream of every provider whose streams share one connection.
#[cfg(any(feature = "alpaca", feature = "lse", feature = "massive"))]
pub mod shared_stream;

/// Defines how to connect to a socket and subscribe to market data streams.
///
/// Subscribers may carry state such as authentication credentials.
/// The trait requires `Clone` to support reconnection (subscribers are cloned
/// into the reconnect closure).
pub trait Subscriber: Clone + Send + Sync {
    type SubMapper: SubscriptionMapper;

    /// What a successful subscribe hands the stream to read from.
    ///
    /// A [`WebSocket`] of its own for almost every exchange, and the only transport the standard
    /// [`MarketStream`](crate::MarketStream) initialisation accepts. A subscriber whose streams
    /// share one connection instead hands out a per-stream view of it, and pairs with a
    /// [`MarketStream`](crate::MarketStream) of its own that knows how to read that view.
    ///
    /// `Send`, because a stream's transport is moved into the task that drives it.
    type Transport: Send;

    /// The network options every connection this subscriber opens is made with, including any
    /// request a stream makes while it starts up, such as an order book snapshot fetched over
    /// HTTP (see [`SnapshotFetcher`](crate::SnapshotFetcher)).
    fn network(&self) -> &NetworkOptions;

    /// Connect, or attach to a shared connection, and subscribe to `subscriptions`, waiting until
    /// the venue has acknowledged them.
    ///
    /// # Bounds and cancellation
    /// Each step that waits on the venue should be bounded: connect with [`connect_with`] and
    /// [`Self::network`]'s options, with [`Connector::connect_timeout`] as the connect timeout
    /// where they set none, and wait for acknowledgements for at most
    /// [`Connector::subscription_timeout`]. Whatever is left unbounded is caught only by the
    /// stream's [`init_timeout`](crate::streams::consumer::MarketStreamOptions::init_timeout),
    /// which drops the returned future where it waits: an implementation must allow that at any
    /// `.await`, holding what it opens in the future itself.
    fn subscribe<Exchange, Instrument, Kind>(
        &self,
        subscriptions: &[Subscription<Exchange, Instrument, Kind>],
    ) -> impl Future<Output = Result<Subscribed<Instrument::Key, Self::Transport>, SocketError>> + Send
    where
        Exchange: Connector + Send + Sync,
        Kind: SubscriptionKind + Send + Sync,
        Instrument: InstrumentData,
        Subscription<Exchange, Instrument, Kind>:
            Identifier<Exchange::Channel> + Identifier<Exchange::Market>;
}

/// The outcome of a successful [`Subscriber::subscribe`].
#[derive(Debug)]
pub struct Subscribed<InstrumentKey, Transport = WebSocket> {
    /// The connection, or view of one, that the subscribed events arrive on.
    pub transport: Transport,
    /// Each confirmed subscription's identifier, mapped to its instrument key.
    pub map: Map<InstrumentKey>,
    /// Frames that arrived during validation without being a confirmation, in arrival order —
    /// typically the first events of an already-confirmed subscription. They are the stream's first
    /// input and must be processed before anything read from `transport`.
    ///
    /// Raw WebSocket frames whatever the transport: a shared connection relays the frames it reads,
    /// so every stream parses its input the same way.
    pub buffered_websocket_events: Vec<WsMessage>,
}

/// `network`, with `timeout` as its connect timeout unless it sets one of its own: a venue's
/// default connect timeout yields to the caller's.
pub(crate) fn connect_options(network: &NetworkOptions, timeout: Duration) -> NetworkOptions {
    match network.connect_timeout() {
        Some(_) => network.clone(),
        None => network.clone().with_connect_timeout(timeout),
    }
}

/// Standard [`Subscriber`] for [`WebSocket`]s suitable for most exchanges, for unauthenticated
/// market data streams.
///
/// Each stream opens a connection of its own, made as the subscriber's [`NetworkOptions`] say
/// (none set by default): see [`Self::with_network`].
#[derive(Clone, Debug, Default)]
pub struct WebSocketSubscriber {
    network: NetworkOptions,
}

impl WebSocketSubscriber {
    /// A subscriber making its connections with the default [`NetworkOptions`].
    pub fn new() -> Self {
        Self::default()
    }

    /// The same subscriber making its connections as `network` says: from its local address,
    /// with its TLS configuration in place of the default, and bounded by its connect timeout in
    /// place of the venue's ([`Connector::connect_timeout`]). They hold on every connection a
    /// stream subscribed through it opens, its reconnects included, and on the HTTP requests a
    /// stream makes while it starts up, such as Binance's order book snapshots. The options
    /// replace any set before. WebSocket connections do not follow the environment's proxy
    /// variables, while those HTTP requests do (see [`NetworkOptions`] § Proxies).
    ///
    /// # Connect timeout
    /// Two other bounds can end an attempt before the options' connect timeout does:
    /// - The stream's initialisation timeout
    ///   ([`MarketStreamOptions::with_init_timeout`](crate::streams::consumer::MarketStreamOptions::with_init_timeout),
    ///   60 s by default) covers the connect too, so a longer connect timeout ends in
    ///   [`DataError::InitTimeout`](crate::error::DataError::InitTimeout) unless that is raised
    ///   with it.
    /// - Each Binance order book snapshot request has 10 s in all, its connect included
    ///   ([`HTTP_BOOK_L2_SNAPSHOT_TIMEOUT`](crate::exchange::binance::book::l2::HTTP_BOOK_L2_SNAPSHOT_TIMEOUT)),
    ///   which a longer connect timeout does not extend. A snapshot request that times out,
    ///   connecting or later, is reported as
    ///   [`DataError::Socket`](crate::error::DataError::Socket), not as
    ///   [`DataError::ConnectTimeout`](crate::error::DataError::ConnectTimeout).
    #[must_use]
    pub fn with_network(self, network: NetworkOptions) -> Self {
        Self { network }
    }
}

impl Subscriber for WebSocketSubscriber {
    type SubMapper = WebSocketSubMapper;
    type Transport = WebSocket;

    fn network(&self) -> &NetworkOptions {
        &self.network
    }

    async fn subscribe<Exchange, Instrument, Kind>(
        &self,
        subscriptions: &[Subscription<Exchange, Instrument, Kind>],
    ) -> Result<Subscribed<Instrument::Key, Self::Transport>, SocketError>
    where
        Exchange: Connector + Send + Sync,
        Kind: SubscriptionKind + Send + Sync,
        Instrument: InstrumentData,
        Subscription<Exchange, Instrument, Kind>:
            Identifier<Exchange::Channel> + Identifier<Exchange::Market>,
    {
        // Define variables for logging ergonomics
        let exchange = Exchange::ID;
        let url = Exchange::url()?;
        debug!(%exchange, %url, ?subscriptions, "subscribing to WebSocket");

        // Connect to exchange
        let network = connect_options(&self.network, Exchange::connect_timeout());
        let mut websocket = connect_with(url, &network).await?;
        debug!(%exchange, ?subscriptions, "connected to WebSocket");

        // Map &[Subscription<Exchange, Kind>] to SubscriptionMeta
        let SubscriptionMeta {
            instrument_map,
            ws_subscriptions,
        } = Self::SubMapper::map::<Exchange, Instrument, Kind>(subscriptions);

        // Send Subscriptions over WebSocket
        for subscription in ws_subscriptions {
            debug!(%exchange, payload = ?subscription, "sending exchange subscription");
            websocket
                .send(subscription)
                .await
                .map_err(|error| SocketError::WebSocket(Box::new(error)))?;
        }

        // Validate Subscription responses
        let (map, buffered_websocket_events) = Exchange::SubValidator::validate::<
            Exchange,
            Instrument::Key,
            Kind,
        >(instrument_map, &mut websocket)
        .await?;

        debug!(%exchange, "successfully initialised WebSocket stream with confirmed Subscriptions");
        Ok(Subscribed {
            transport: websocket,
            map,
            buffered_websocket_events,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exchange::bybit::Bybit,
        test_support::{StallingServer, stalling_bybit_trades},
    };

    #[tokio::test(start_paused = true)]
    async fn a_connect_that_never_completes_fails_after_the_connectors_connect_timeout() {
        let started = tokio::time::Instant::now();

        let result = WebSocketSubscriber::default()
            .subscribe(&[stalling_bybit_trades()])
            .await;

        let timeout = <Bybit<StallingServer> as Connector>::connect_timeout();
        assert_eq!(timeout, std::time::Duration::from_secs(10));
        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), timeout);
    }

    #[tokio::test(start_paused = true)]
    async fn the_network_options_connect_timeout_replaces_the_connectors() {
        let timeout = Duration::from_secs(3);
        let started = tokio::time::Instant::now();

        let result = WebSocketSubscriber::new()
            .with_network(NetworkOptions::default().with_connect_timeout(timeout))
            .subscribe(&[stalling_bybit_trades()])
            .await;

        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), timeout);
    }

    #[test]
    fn with_network_sets_the_options_the_subscriber_reports() {
        let address = std::net::IpAddr::from([127, 0, 0, 2]);

        let subscriber = WebSocketSubscriber::new()
            .with_network(NetworkOptions::default().with_local_address(address));

        assert_eq!(subscriber.network().local_address(), Some(address));
    }

    #[test]
    fn connect_options_keep_a_connect_timeout_the_caller_set() {
        let set = NetworkOptions::default().with_connect_timeout(Duration::from_secs(3));

        let options = connect_options(&set, Duration::from_secs(10));

        assert_eq!(options.connect_timeout(), Some(Duration::from_secs(3)));
    }

    #[test]
    fn connect_options_take_the_venues_connect_timeout_when_the_caller_set_none() {
        let address = std::net::IpAddr::from([127, 0, 0, 2]);
        let unset = NetworkOptions::default().with_local_address(address);

        let options = connect_options(&unset, Duration::from_secs(10));

        assert_eq!(options.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(options.local_address(), Some(address));
    }
}
