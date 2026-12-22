//! Live WebSocket subscription: authentication, the pre-subscribe guards, and the subscribe flow.

use super::{
    connection::{AttachRequest, LseAttachment, LseConnection, close_cause},
    mapper::LseSubMapper,
    market::{self, Listing},
};
use crate::exchange::lse::transport::api_key_from_env;
use crate::exchange::osi;
use crate::{
    Identifier,
    exchange::Connector,
    instrument::InstrumentData,
    subscriber::{Subscribed, Subscriber, mapper::SubscriptionMapper},
    subscription::{Subscription, SubscriptionKind, SubscriptionMeta},
};
use fnv::{FnvHashMap, FnvHashSet};
use futures::{SinkExt, StreamExt};
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    error::SocketError,
    protocol::{
        network::NetworkOptions,
        websocket::{WebSocket, WsMessage},
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use smol_str::SmolStr;
use std::{fmt, sync::Arc, time::Duration};
use tracing::{debug, warn};
use url::Url;

/// How long to wait for the `authenticated` frame.
///
/// Generous because that frame is not small — it enumerates every symbol the key may subscribe to,
/// which was over eight thousand entries when measured.
const AUTH_TIMEOUT: Duration = Duration::from_secs(15);

/// The API key the WebSocket authenticates with.
///
/// `Debug` is implemented manually to redact the key: subscribers are routinely logged with `?`,
/// and a credential that reaches a log line has effectively been disclosed.
#[derive(Clone)]
pub struct LseCredentials {
    api_key: String,
}

impl fmt::Debug for LseCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LseCredentials")
            .field("api_key", &"[REDACTED]")
            .finish()
    }
}

impl LseCredentials {
    /// Construct credentials from an explicit key.
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
        }
    }

    /// Construct credentials from the `LSE_API_KEY` environment variable.
    ///
    /// # Errors
    /// Returns [`SocketError::Subscribe`] if the variable is unset or does not hold valid UTF-8.
    /// The message names the variable and never its value; the REST clients read the same variable
    /// through the same helper, so the redaction cannot drift between the two surfaces.
    pub fn from_env() -> Result<Self, SocketError> {
        let api_key = api_key_from_env().map_err(SocketError::Subscribe)?;

        Ok(Self::new(api_key))
    }
}

/// The London Strategic Edge WebSocket subscriber.
///
/// # Why this provider needs a subscriber of its own
/// Authentication is a **message**, not a header, and subscriptions are only accepted after the
/// server answers it — so [`Connector::requests`] alone cannot express the flow.
///
/// The handshake also produces something the guards below need: the `authenticated` frame
/// enumerates every symbol the key may subscribe to on that socket. See [`Self::subscribe`].
///
/// # ⚠️ One connection per socket per key: clone the subscriber, do not build a second one
/// The provider allows a key **one** connection per socket, so every stream this subscriber and its
/// clones open on a socket shares one connection — whatever the market, the kind or the option
/// underlying, and across every `subscribe` call. Streams on different sockets (the London socket's
/// [`LseCrypto`](super::LseCrypto) beside the data socket's [`LseFx`](super::LseFx), say) hold one
/// connection each. [`StreamBuilder::subscribe`](crate::streams::builder::StreamBuilder::subscribe)
/// clones the subscriber it is given, so passing one subscriber, or clones of it, to every call is
/// all sharing takes. See [`connection`](super::connection).
///
/// A subscriber built separately — a second [`LseSubscriber::new`] or [`LseSubscriber::from_env`]
/// for the same key — opens connections of its own, and the provider refuses the second on a
/// socket: the stream fails with [`SocketError::ConnectionLimit`].
///
/// # Example
/// ```ignore
/// use rustrade_data::exchange::lse::{LseCrypto, live::LseSubscriber};
/// use rustrade_data::streams::Streams;
/// use rustrade_data::subscription::trade::PublicTrades;
/// use rustrade_instrument::instrument::market_data::kind::MarketDataInstrumentKind;
///
/// let subscriber = LseSubscriber::from_env()?;
///
/// let streams = Streams::<PublicTrades>::builder()
///     .subscribe(subscriber, [(
///         LseCrypto::default(), "btc", "usd", MarketDataInstrumentKind::Spot, PublicTrades,
///     )])
///     .init()
///     .await?;
/// ```
#[derive(Clone, Debug)]
pub struct LseSubscriber {
    connection: Arc<LseConnection>,
    /// Sockets chosen with [`Self::with_endpoint`] in place of a connector's own.
    endpoints: FnvHashMap<ExchangeId, Url>,
}

impl LseSubscriber {
    /// Construct a subscriber with the provided credentials.
    ///
    /// Each call opens connections of its own when first used; clone the result to share them.
    pub fn new(credentials: LseCredentials) -> Self {
        Self {
            connection: Arc::new(LseConnection::new(credentials, NetworkOptions::default())),
            endpoints: FnvHashMap::default(),
        }
    }

    /// The same subscriber making its connections as `network` says: from its local address,
    /// with its TLS configuration in place of the default, and bounded by its connect timeout in
    /// place of the connector's. They hold on every connection it opens, its reconnects
    /// included. The options replace any set before.
    ///
    /// A connect timeout longer than the stream's initialisation timeout
    /// ([`MarketStreamOptions::with_init_timeout`](crate::streams::consumer::MarketStreamOptions::with_init_timeout),
    /// 60 s by default) ends in [`DataError::InitTimeout`](crate::error::DataError::InitTimeout)
    /// unless that is raised with it.
    ///
    /// Call it before cloning the subscriber or subscribing through it: the result opens
    /// connections of its own, so a clone made *before* this call, and any stream already open,
    /// keeps its own connections and the options it had. Streaming over the same socket through
    /// both is then a second connection on the key, which the provider refuses.
    #[must_use]
    pub fn with_network(self, network: NetworkOptions) -> Self {
        Self {
            connection: Arc::new(LseConnection::new(
                self.connection.credentials().clone(),
                network,
            )),
            ..self
        }
    }

    /// Construct a subscriber from the `LSE_API_KEY` environment variable.
    ///
    /// # Errors
    /// See [`LseCredentials::from_env`].
    pub fn from_env() -> Result<Self, SocketError> {
        Ok(Self::new(LseCredentials::from_env()?))
    }

    /// Stream `exchange`'s subscriptions over `url` rather than over the connector's own socket.
    ///
    /// For a socket that serves the market better than the default — futures or the major forex
    /// pairs over [`WEBSOCKET_URL_CHICAGO`](super::WEBSOCKET_URL_CHICAGO) — or a host the provider
    /// adds. Connections are per URL, so `exchange` then shares a connection with every connector
    /// streaming over the same `url`, and none with its default socket.
    ///
    /// A clone made *before* this call keeps the connector's own socket.
    ///
    /// # Caller obligations
    /// - `url` receives the API key in the `auth` message, so use `wss` unless it is a loopback
    ///   test server: over `ws` the key crosses the network in clear text.
    /// - The guards that refuse a misrouted listing check it against the *connector*, not against
    ///   `url`. Pointing a connector at a socket that does not stream its market passes them, and
    ///   the provider then confirms each subscription and sends nothing for it.
    ///
    /// # Errors
    /// Returns [`SocketError::Subscribe`] if `exchange` is not a London Strategic Edge connector,
    /// or `url` is not a `ws` or `wss` URL.
    pub fn with_endpoint(mut self, exchange: ExchangeId, url: Url) -> Result<Self, SocketError> {
        if market::dataset(exchange).is_none() {
            return Err(SocketError::Subscribe(format!(
                "{exchange} is not a London Strategic Edge connector, so it has no socket to \
                 replace"
            )));
        }

        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(SocketError::Subscribe(format!(
                "{url} is not a websocket URL (ws or wss), so {exchange} cannot stream over it"
            )));
        }

        self.endpoints.insert(exchange, url);
        Ok(self)
    }

    /// How many handles share this subscriber's connections: this subscriber and each clone of it.
    #[cfg(test)]
    pub(crate) fn connection_handles(&self) -> usize {
        Arc::strong_count(&self.connection)
    }
}

impl Subscriber for LseSubscriber {
    type SubMapper = LseSubMapper;
    type Transport = LseAttachment;

    fn network(&self) -> &NetworkOptions {
        self.connection.network()
    }

    /// Attach the batch to this subscriber's shared connection to the connector's socket —
    /// connecting and authenticating first if nothing is attached yet — check it, then subscribe
    /// whatever the connection does not already hold.
    ///
    /// # ⚠️ Every guard runs before the first subscribe leaves the client, deliberately
    /// This surface confirms a subscription to a symbol it does not stream: it answers
    /// `subscribed`, never errors, never ticks, **and holds one of the connection's slots** until
    /// it is unsubscribed — which nothing would prompt, since a confirmation is all the client ever
    /// sees. So every symbol is checked first, and a batch that fails costs nothing:
    /// - **The listing is checked against the connector**, before connecting: `.L` on UK equities,
    ///   `.EU` on European, `.TO` on Canadian, `.F` on futures, a `BASE/QUOTE` pair on FX, crypto
    ///   and CFDs, and on US equities none of those suffixes nor a listing no socket streams. A
    ///   misrouted symbol is otherwise indistinguishable from a routed one: every socket's
    ///   catalogue lists the same labelled symbols.
    /// - **Membership of the socket's catalogue is enforced.** A symbol the provider does not offer
    ///   fails the batch.
    /// - **The category is only cross-checked when the provider supplies a label this integration
    ///   recognises.** Most of a socket's entries carry no `category` key at all — and some carry
    ///   neither `category` nor `name` — so absence is normal and can never be treated as a
    ///   mismatch. Neither can a label we do not know: only one we recognise as belonging to a
    ///   *different* connector is evidence of anything.
    ///
    /// None of them catches a symbol two sockets both stream, such as `BTC/USD` on the data and
    /// London sockets: it streams wherever it is sent.
    ///
    /// The subscription cap is enforced in the same pass, because an over-cap batch is rejected
    /// *anonymously*: the provider's rejection does not name the symbol it refused, leaving no
    /// partial recovery. Failing the whole batch before sending is the only outcome that does not
    /// leave the caller guessing which subscriptions survived.
    ///
    /// # ⚠️ The cap is the connection's, not the batch's
    /// Every stream sharing the connection draws on one subscription cap, so a batch is checked
    /// against what the connection would hold with it: the symbols and underlyings already held by
    /// other streams count, and a symbol one of them already holds costs nothing more. A batch that
    /// fits on its own can therefore be refused here.
    ///
    /// Should the provider reject a subscribe anyway, the batch fails and whatever it sent is
    /// unsubscribed again, so a failed batch still holds no slot.
    ///
    /// # Option contracts subscribe per underlying
    /// On [`LseOptions`](super::LseOptions) one subscribe covers an underlying's whole chain, so the
    /// batch is reduced to its distinct underlyings: that is what is sent, what the cap counts, and
    /// what the provider confirms. Every contract must spell an OSI symbol, checked before
    /// connecting. The offered-symbol check does not apply: the handshake's list does not hold every
    /// underlying that has options (index roots are absent from it), and an underlying with no
    /// options is rejected by the provider **by name** rather than confirmed.
    ///
    /// # Errors
    /// - [`SocketError::ConnectionLimit`] if another connection holds the key's one connection to
    ///   the socket.
    /// - [`SocketError::Subscribe`] if the batch is empty, a symbol's listing does not match the
    ///   connector, the key is rejected, the handshake times out, the batch would take the
    ///   connection over its subscription cap, any requested symbol is not offered, or — on the
    ///   options connector — any contract has no OSI symbol or names an underlying with no options.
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
        let exchange = Exchange::ID;
        let url = match self.endpoints.get(&exchange) {
            Some(url) => url.clone(),
            None => Exchange::url()?,
        };
        debug!(%exchange, %url, ?subscriptions, "subscribing to London Strategic Edge WebSocket");

        let Some(kind) = subscriptions
            .first()
            .map(|subscription| subscription.kind.as_str())
        else {
            return Err(SocketError::Subscribe(format!(
                "no subscriptions were given to subscribe to on {exchange}"
            )));
        };

        let markets = requested_markets::<Exchange, Instrument, Kind>(subscriptions);

        // Checked before attaching: neither a misrouted symbol nor a contract with no OSI symbol
        // needs a socket to reject.
        check_listings(exchange, &markets)?;
        let underlyings = subscribes_per_underlying(exchange)
            .then(|| option_underlyings(exchange, &markets))
            .transpose()?;

        // Only the instrument map is taken from the mapper. The subscribe payloads are built by
        // the connection instead, because it alone knows what the socket already holds --
        // `Connector::requests` is a static function with no access to that. Both routes build
        // their payloads with `subscribe_message`, so they cannot drift apart.
        let SubscriptionMeta {
            instrument_map,
            ws_subscriptions: _,
        } = Self::SubMapper::map::<Exchange, Instrument, Kind>(subscriptions);

        let transport = self
            .connection
            .attach(AttachRequest {
                exchange,
                url,
                kind,
                markets,
                underlyings,
                timeout: Exchange::subscription_timeout(),
                connect_timeout: Exchange::connect_timeout(),
            })
            .await?;

        debug!(%exchange, "attached to the London Strategic Edge connection");
        Ok(Subscribed {
            transport,
            map: instrument_map,
            // The connection routes every frame for the batch into `transport` from the moment it
            // is registered, so nothing is read ahead of it.
            buffered_websocket_events: Vec::new(),
        })
    }
}

/// Build the subscribe payload for one symbol.
///
/// Shared with [`Connector::requests`] so the two routes into this protocol cannot disagree about
/// its shape.
pub(super) fn subscribe_message(symbol: &str) -> WsMessage {
    WsMessage::text(json!({ "action": "subscribe", "symbol": symbol }).to_string())
}

/// Build the subscribe payload for every option contract on `underlying`.
pub(super) fn subscribe_options_message(underlying: &str) -> WsMessage {
    WsMessage::text(json!({ "action": "subscribe_options", "underlying": underlying }).to_string())
}

/// Build the payload releasing one symbol's subscription and its slot.
///
/// Answered by an `unsubscribed` frame, and ticks stop at once.
pub(super) fn unsubscribe_message(symbol: &str) -> WsMessage {
    WsMessage::text(json!({ "action": "unsubscribe", "symbol": symbol }).to_string())
}

/// Build the payload releasing an underlying's option chain and its slot.
///
/// Answered by an `options_unsubscribed` frame.
pub(super) fn unsubscribe_options_message(underlying: &str) -> WsMessage {
    WsMessage::text(
        json!({ "action": "unsubscribe_options", "underlying": underlying }).to_string(),
    )
}

/// Whether `exchange` subscribes per option underlying rather than per symbol.
///
/// The one place that decision is made. The subscriber, the confirmation count, the transformer and
/// the stream all ask it, so they cannot disagree about which dataset fans out.
pub(super) fn subscribes_per_underlying(exchange: ExchangeId) -> bool {
    exchange == ExchangeId::LseOptions
}

/// Reject a batch naming a symbol whose listing `exchange`'s socket does not stream.
///
/// # Errors
/// Returns [`SocketError::Subscribe`] naming every such symbol and why.
pub(super) fn check_listings(exchange: ExchangeId, markets: &[SmolStr]) -> Result<(), SocketError> {
    let Some(dataset) = market::dataset(exchange) else {
        return Ok(());
    };

    let misrouted = markets
        .iter()
        .filter_map(|symbol| {
            market::misrouted(dataset.listing, symbol).map(|why| format!("{symbol} {why}"))
        })
        .collect::<Vec<_>>();

    if misrouted.is_empty() {
        return Ok(());
    }

    let expected = match dataset.listing {
        Listing::Pair => "BASE/QUOTE pairs".to_owned(),
        Listing::Suffixed(suffix) => format!("symbols ending in {suffix}"),
        Listing::Domestic => "US tickers".to_owned(),
        Listing::OptionContract => "OSI option contracts".to_owned(),
    };

    Err(SocketError::Subscribe(format!(
        "{exchange} streams {expected}, and {misrouted:?} - the provider confirms a symbol its \
         socket does not stream and then sends nothing for it, while holding a subscription slot, \
         so the batch is rejected before anything is sent",
    )))
}

/// The distinct underlyings a batch of option contracts subscribes to, in the order requested.
///
/// # Errors
/// Returns [`SocketError::Subscribe`] naming every requested symbol that is not an OSI contract
/// symbol — an instrument that is not an option, or whose root, expiry or strike OSI cannot
/// carry.
pub(super) fn option_underlyings(
    exchange: ExchangeId,
    markets: &[SmolStr],
) -> Result<Vec<SmolStr>, SocketError> {
    let mut seen = FnvHashSet::default();
    let mut underlyings = Vec::<SmolStr>::new();
    let mut unspellable = Vec::new();

    for market in markets {
        match osi::root(market) {
            Some(root) => {
                if seen.insert(root) {
                    underlyings.push(SmolStr::new(root));
                }
            }
            None => unspellable.push(market.as_str()),
        }
    }

    if !unspellable.is_empty() {
        return Err(SocketError::Subscribe(format!(
            "{exchange} subscribes option contracts by OSI symbol (root, YYMMDD, C or P, strike in \
             thousandths as eight digits), and {unspellable:?} have none - each must be an option \
             instrument on a root of at most six characters, expiring in 2000-2099, whose strike \
             is positive, has at most three decimal places and is below 100,000",
        )));
    }

    Ok(underlyings)
}

/// The distinct symbols a batch will subscribe to, in the order they were requested.
///
/// Two subscriptions naming one symbol are one slot and one confirmation, and the instrument map
/// is keyed the same way — so sending a payload per *subscription* would over-count against the
/// cap and leave the handshake waiting for a confirmation that never comes.
///
/// The batch is not bounded by the subscription cap: on the options dataset each entry is a
/// *contract*, and one underlying can carry thousands of them into a single slot. Hence the
/// seen-set rather than a linear scan, which would make a large option batch quadratic.
fn requested_markets<Exchange, Instrument, Kind>(
    subscriptions: &[Subscription<Exchange, Instrument, Kind>],
) -> Vec<SmolStr>
where
    Exchange: Connector,
    Subscription<Exchange, Instrument, Kind>: Identifier<Exchange::Market>,
{
    let mut seen =
        FnvHashSet::<SmolStr>::with_capacity_and_hasher(subscriptions.len(), Default::default());
    let mut markets = Vec::<SmolStr>::with_capacity(subscriptions.len());

    for subscription in subscriptions {
        let market = Identifier::<Exchange::Market>::id(subscription);
        let symbol = SmolStr::new(market.as_ref());

        if seen.insert(symbol.clone()) {
            markets.push(symbol);
        }
    }

    markets
}

/// Reject a batch that would take the connection past what it may hold.
///
/// `added` counts the slots the batch needs that the connection does not hold yet — distinct
/// symbols, or on the options dataset distinct underlyings — and `held` the slots other streams on
/// the connection already hold. The cap is the connection's, so both count against it.
///
/// # Errors
/// Returns [`SocketError::Subscribe`] if `held + added` exceeds `max_subscriptions`.
pub(super) fn check_subscription_cap(
    exchange: ExchangeId,
    added: usize,
    held: usize,
    max_subscriptions: Option<u32>,
) -> Result<(), SocketError> {
    let Some(max) = max_subscriptions else {
        // Refusing here would break any tier whose cap this integration cannot read, and the
        // provider still rejects an over-subscription observably. Proceed, but say so.
        warn!(
            %exchange,
            "London Strategic Edge reported no subscription cap; the batch cannot be checked \
             before it is sent",
        );
        return Ok(());
    };

    let cap = usize::try_from(max).unwrap_or(usize::MAX);
    if held.saturating_add(added) > cap {
        let unit = if subscribes_per_underlying(exchange) {
            "option underlyings"
        } else {
            "symbols"
        };

        return Err(SocketError::Subscribe(format!(
            "{added} {unit} requested on {exchange} beyond the {held} subscriptions this \
             connection already holds, but it holds at most {cap} - the cap is shared by every \
             stream opened by this subscriber and its clones, and the provider's rejection does \
             not name the subscriptions it refuses, so there is no partial subscription to recover \
             and the batch is rejected before it is sent",
        )));
    }

    Ok(())
}

/// The handshake's symbol list, indexed once per connection for the per-batch guard.
///
/// The list ran to over eight thousand entries when measured, and every batch attached to a
/// connection is checked against it.
#[derive(Debug, Default)]
pub(super) struct OfferedSymbols(FnvHashMap<SmolStr, Option<SmolStr>>);

impl OfferedSymbols {
    /// Index the `authenticated` frame's symbols by spelling, keeping each one's category.
    pub(super) fn new(symbols: Vec<LseSymbol>) -> Self {
        Self(
            symbols
                .into_iter()
                .map(|entry| (entry.symbol, entry.category))
                .collect(),
        )
    }
}

/// Check every requested symbol against the list the handshake published.
///
/// # Errors
/// Returns [`SocketError::Subscribe`] if a symbol is not offered, or if one is offered under a
/// category that contradicts the dataset being subscribed on.
pub(super) fn check_symbols_are_offered(
    exchange: ExchangeId,
    markets: &[SmolStr],
    offered: &OfferedSymbols,
) -> Result<(), SocketError> {
    if offered.0.is_empty() {
        warn!(
            %exchange,
            "London Strategic Edge published no symbol list; a typo'd symbol will be confirmed and \
             then never tick",
        );
        return Ok(());
    }

    let expected = market::dataset(exchange)
        .map(|dataset| dataset.categories)
        .unwrap_or_default();

    let mut unknown = Vec::new();
    let mut miscategorised = Vec::new();

    for market in markets {
        match offered.0.get(market.as_str()) {
            None => unknown.push(market.as_str()),
            Some(category) => {
                if let Some(category) = category.as_deref()
                    && !expected.contains(&category)
                    && market::CATEGORIES.contains(&category)
                {
                    miscategorised.push(format!("{market} is {category}"));
                }
            }
        }
    }

    if !unknown.is_empty() {
        return Err(SocketError::Subscribe(format!(
            "London Strategic Edge does not offer {unknown:?} on its WebSocket - a symbol may be \
             reachable through the catalog or the candle store and still be absent here, and \
             subscribing to one the provider does not offer is CONFIRMED rather than rejected, \
             then never ticks, while holding a subscription slot for the life of the connection",
        )));
    }

    if !miscategorised.is_empty() {
        return Err(SocketError::Subscribe(format!(
            "London Strategic Edge categorises {miscategorised:?}, which does not match {exchange} \
             (expected {expected:?}) - the symbol exists, but belongs to a different connector \
             than the one being subscribed",
        )));
    }

    Ok(())
}

/// Authenticate, and return the frame the provider answers with.
pub(super) async fn authenticate(
    websocket: &mut WebSocket,
    credentials: &LseCredentials,
) -> Result<LseAuthenticated, SocketError> {
    let auth = json!({ "action": "auth", "api_key": credentials.api_key }).to_string();

    websocket
        .send(WsMessage::text(auth))
        .await
        .map_err(|error| SocketError::WebSocket(Box::new(error)))?;

    tokio::time::timeout(AUTH_TIMEOUT, async {
        loop {
            match websocket.next().await {
                Some(Ok(WsMessage::Text(text))) => {
                    if let Some(result) = read_auth_frame(text.as_str()) {
                        return result;
                    }
                }
                Some(Ok(WsMessage::Binary(bytes))) => {
                    if let Ok(text) = std::str::from_utf8(&bytes)
                        && let Some(result) = read_auth_frame(text)
                    {
                        return result;
                    }
                }
                Some(Ok(message)) => {
                    if let Some(cause) = close_cause(&message) {
                        return Err(SocketError::Subscribe(format!(
                            "WebSocket closed during London Strategic Edge authentication: {cause}"
                        )));
                    }
                }
                Some(Err(error)) => return Err(SocketError::WebSocket(Box::new(error))),
                None => {
                    return Err(SocketError::Subscribe(
                        "WebSocket closed before London Strategic Edge authentication completed"
                            .to_owned(),
                    ));
                }
            }
        }
    })
    .await
    .map_err(|_| {
        SocketError::Subscribe(format!(
            "London Strategic Edge authentication timed out after {AUTH_TIMEOUT:?}"
        ))
    })?
}

/// Classify one frame received while awaiting authentication.
///
/// `None` means "not an answer to the auth request" — the server opens with a `welcome` frame
/// before the key is ever sent, so waiting for a specific frame rather than any frame is what
/// separates being connected from being authenticated.
fn read_auth_frame(text: &str) -> Option<Result<LseAuthenticated, SocketError>> {
    match serde_json::from_str::<LseAuthFrame>(text).ok()? {
        LseAuthFrame::Authenticated(authenticated) => Some(Ok(authenticated)),
        LseAuthFrame::Error { code, message } => {
            let code = code.as_deref().unwrap_or("unknown");
            let message = message.as_deref().unwrap_or("no message");

            Some(Err(if code == TOO_MANY_CONNECTIONS {
                SocketError::ConnectionLimit(format!(
                    "London Strategic Edge refused the connection ({code}): {message} (a key holds \
                     one connection per socket: another subscriber built separately, or another \
                     process, holds it. Streams sharing a socket must be opened by clones of one \
                     subscriber)"
                ))
            } else {
                SocketError::Subscribe(format!(
                    "London Strategic Edge rejected authentication ({code}): {message}"
                ))
            }))
        }
        LseAuthFrame::Other => None,
    }
}

/// The code of the `error` frame that refuses a connection over the key's per-socket limit.
const TOO_MANY_CONNECTIONS: &str = "TOO_MANY_CONNECTIONS";

/// A frame that may arrive while awaiting authentication.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum LseAuthFrame {
    Authenticated(LseAuthenticated),
    Error {
        #[serde(default)]
        code: Option<SmolStr>,
        #[serde(default)]
        message: Option<SmolStr>,
    },
    /// The `welcome` frame, and anything else this integration does not model.
    #[serde(other)]
    Other,
}

/// The provider's answer to a successful `auth`.
///
/// Its symbol list is what the pre-subscribe guards check against — see
/// [`LseSubscriber::subscribe`].
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct LseAuthenticated {
    /// The key's plan, as the provider names it (`registered` on a free key).
    #[serde(default)]
    pub tier: Option<SmolStr>,

    /// Subscriptions this connection may hold, shared between symbols and option underlyings: 16
    /// on a free key when measured, per connection rather than per key.
    ///
    /// `None` if the provider did not report one, in which case the batch cannot be checked before
    /// it is sent.
    #[serde(default)]
    pub max_subscriptions: Option<u32>,

    /// Every symbol the key may subscribe to on this socket.
    ///
    /// # ⚠️ Not every symbol listed streams on this socket
    /// Every socket lists the same labelled symbols beside its own unlabelled ones, and confirms
    /// any of them; only the ones its markets cover tick. See [`LseSubscriber::subscribe`].
    ///
    /// # ⚠️ This is not the same population as the REST catalogue
    /// A symbol reachable on one of the provider's surfaces need not be reachable on all of them —
    /// at least one series with tens of millions of historical ticks is absent from this list
    /// entirely. Its length also drifts week to week, so nothing should assert a count.
    #[serde(default)]
    pub symbols: Vec<LseSymbol>,
}

impl fmt::Debug for LseAuthenticated {
    /// Summarises the symbol list rather than printing it.
    ///
    /// The list ran to over eight thousand entries when measured, and this type is reachable from
    /// tracing fields — deriving `Debug` would put megabytes into a single log line.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LseAuthenticated")
            .field("tier", &self.tier)
            .field("max_subscriptions", &self.max_subscriptions)
            .field("symbols", &format_args!("<{} offered>", self.symbols.len()))
            .finish()
    }
}

/// One entry of the handshake's symbol list.
///
/// # ⚠️ Every field but `symbol` may be absent
/// Entries are not uniform: roughly half carry no `category`, and at least one arrives as
/// `{"symbol": "ES.F"}` — missing keys rather than null values. This is why the category check can
/// only reject a *contradiction* and never an absence.
#[derive(Clone, PartialEq, Eq, Debug, Deserialize, Serialize)]
pub struct LseSymbol {
    /// The display symbol, exactly as a subscribe must spell it.
    pub symbol: SmolStr,

    /// The instrument's descriptive name, where the provider publishes one.
    #[serde(default)]
    pub name: Option<SmolStr>,

    /// The dataset the provider files this symbol under, where it publishes one.
    #[serde(default)]
    pub category: Option<SmolStr>,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::exchange::lse::LseFx;
    use crate::subscription::trade::PublicTrades;
    use rustrade_instrument::instrument::market_data::MarketDataInstrument;
    use rustrade_instrument::instrument::market_data::kind::MarketDataInstrumentKind;

    fn authenticated(symbols: &[(&str, Option<&str>)], max: Option<u32>) -> LseAuthenticated {
        LseAuthenticated {
            tier: Some("registered".into()),
            max_subscriptions: max,
            symbols: symbols
                .iter()
                .map(|(symbol, category)| LseSymbol {
                    symbol: SmolStr::new(symbol),
                    name: None,
                    category: category.map(SmolStr::new),
                })
                .collect(),
        }
    }

    fn markets(symbols: &[&str]) -> Vec<SmolStr> {
        symbols.iter().map(SmolStr::new).collect()
    }

    fn categories(exchange: ExchangeId) -> &'static [&'static str] {
        market::dataset(exchange).unwrap().categories
    }

    #[test]
    fn credentials_do_not_print_the_key() {
        let printed = format!("{:?}", LseCredentials::new("super-secret-key"));

        assert!(!printed.contains("super-secret-key"), "{printed}");
        assert!(printed.contains("REDACTED"), "{printed}");
    }

    #[test]
    fn a_subscribe_payload_names_the_symbol_and_nothing_else() {
        let WsMessage::Text(payload) = subscribe_message("EUR/USD") else {
            panic!("expected a text payload");
        };
        let payload: serde_json::Value = serde_json::from_str(payload.as_str()).unwrap();

        assert_eq!(payload, json!({"action": "subscribe", "symbol": "EUR/USD"}));
    }

    /// A misrouted symbol is confirmed and never ticks, while holding a slot, so each connector
    /// refuses a listing its socket does not stream, naming it and why.
    #[test]
    fn a_listing_another_socket_streams_fails_the_batch_naming_it() {
        for (exchange, symbol, why) in [
            (ExchangeId::LseUkEquities, "ASML.EU", "does not end in .L"),
            (ExchangeId::LseEuEquities, "VOD.L", "does not end in .EU"),
            (ExchangeId::LseCaEquities, "AAPL", "does not end in .TO"),
            (ExchangeId::LseFutures, "SP500", "does not end in .F"),
            // The suffix alone names no listing: a ticker must come before it.
            (ExchangeId::LseUkEquities, ".L", "does not end in .L"),
            (
                ExchangeId::LseEquities,
                "VOD.L",
                "streamed by another connector",
            ),
            (
                ExchangeId::LseEquities,
                "RY.TO",
                "streamed by another connector",
            ),
            (
                ExchangeId::LseEquities,
                "0005.HK",
                "which no socket streams",
            ),
            (ExchangeId::LseCrypto, "BTCUSD", "is not a BASE/QUOTE pair"),
            (ExchangeId::LseFx, "EUR_USD", "is not a BASE/QUOTE pair"),
        ] {
            let error = check_listings(exchange, &markets(&[symbol]))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(symbol) && error.contains(why),
                "{exchange}: {error}"
            );
        }
    }

    #[test]
    fn a_listing_the_socket_streams_passes() {
        for (exchange, symbols) in [
            (ExchangeId::LseUkEquities, &["VOD.L", "bp.l"][..]),
            (ExchangeId::LseEuEquities, &["ASML.EU"]),
            (ExchangeId::LseCaEquities, &["RY.TO"]),
            (ExchangeId::LseFutures, &["SP500.F"]),
            (ExchangeId::LseEquities, &["AAPL", "BRK.B", "SPY"]),
            (ExchangeId::LseCrypto, &["BTC/USD"]),
            (ExchangeId::LseCfd, &["XAU/USD", "US500/USD"]),
            (ExchangeId::LseOptions, &["SPY260930C00700000"]),
        ] {
            assert!(
                check_listings(exchange, &markets(symbols)).is_ok(),
                "{exchange}: {symbols:?}"
            );
        }
    }

    #[test]
    fn an_endpoint_replaces_only_a_london_strategic_edge_socket_and_only_with_a_websocket() {
        let subscriber = || LseSubscriber::new(LseCredentials::new("key"));
        let chicago = Url::parse(super::super::WEBSOCKET_URL_CHICAGO).unwrap();

        let moved = subscriber()
            .with_endpoint(ExchangeId::LseFutures, chicago.clone())
            .unwrap();
        assert_eq!(moved.endpoints.get(&ExchangeId::LseFutures), Some(&chicago));

        let error = subscriber()
            .with_endpoint(ExchangeId::BinanceSpot, chicago)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("not a London Strategic Edge connector"),
            "{error}"
        );

        let error = subscriber()
            .with_endpoint(
                ExchangeId::LseFutures,
                Url::parse("https://download.londonstrategicedge.com").unwrap(),
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("not a websocket URL"), "{error}");
    }

    /// Two subscriptions naming one symbol are one slot and one confirmation. Sending two payloads
    /// would leave the validator waiting for a confirmation that never arrives.
    #[test]
    fn repeated_symbols_produce_one_subscribe_each() {
        let subscription = |base: &str| -> Subscription<LseFx, MarketDataInstrument, PublicTrades> {
            Subscription::from((
                LseFx::default(),
                base,
                "usd",
                MarketDataInstrumentKind::Spot,
                PublicTrades,
            ))
        };
        let subscriptions = [
            subscription("eur"),
            subscription("gbp"),
            subscription("eur"),
        ];

        assert_eq!(
            requested_markets(&subscriptions),
            markets(&["EUR/USD", "GBP/USD"])
        );
    }

    #[test]
    fn an_options_subscribe_payload_names_the_underlying_and_nothing_else() {
        let WsMessage::Text(payload) = subscribe_options_message("SPY") else {
            panic!("expected a text payload");
        };
        let payload: serde_json::Value = serde_json::from_str(payload.as_str()).unwrap();

        assert_eq!(
            payload,
            json!({"action": "subscribe_options", "underlying": "SPY"})
        );
    }

    #[test]
    fn only_the_options_dataset_subscribes_per_underlying() {
        assert!(subscribes_per_underlying(ExchangeId::LseOptions));

        for exchange in [
            ExchangeId::LseFx,
            ExchangeId::LseCrypto,
            ExchangeId::LseEquities,
            ExchangeId::LseFutures,
            ExchangeId::LseCfd,
        ] {
            assert!(!subscribes_per_underlying(exchange), "{exchange}");
        }
    }

    /// One subscribe covers a whole chain and is confirmed once, however often it is sent, so the
    /// contracts of one underlying must collapse into a single subscription.
    #[test]
    fn contracts_sharing_an_underlying_collapse_into_one_subscription() {
        let requested = markets(&[
            "SPY260930C00700000",
            "QQQ260930P00500000",
            "SPY260930P00650000",
            "SPY261016C00700000",
        ]);

        assert_eq!(
            option_underlyings(ExchangeId::LseOptions, &requested).unwrap(),
            markets(&["SPY", "QQQ"])
        );
    }

    /// Checked before connecting, and every offender is named — not only the first.
    #[test]
    fn a_contract_with_no_osi_symbol_fails_the_batch_naming_it() {
        let requested = markets(&["SPY260930C00700000", "SPY", "SPY (no OSI symbol for spot)"]);

        let error = option_underlyings(ExchangeId::LseOptions, &requested)
            .unwrap_err()
            .to_string();
        assert!(error.contains(r#""SPY""#), "{error}");
        assert!(error.contains("no OSI symbol for spot"), "{error}");
        assert!(!error.contains("SPY260930C00700000"), "{error}");
    }

    /// On the options dataset a slot holds an underlying, so that is what an over-cap rejection
    /// must count.
    #[test]
    fn an_over_cap_options_batch_is_reported_in_underlyings() {
        let requested = markets(&["SPY", "QQQ", "AAPL"]);
        let error = check_subscription_cap(ExchangeId::LseOptions, requested.len(), 0, Some(2))
            .unwrap_err()
            .to_string();

        assert!(error.contains("3 option underlyings"), "{error}");
        assert!(error.contains("at most 2"), "{error}");
    }

    /// The cap is the connection's: slots other streams on it already hold count, so a batch that
    /// fits on its own is refused when the connection it joins is nearly full.
    #[test]
    fn slots_held_by_other_streams_count_against_the_cap() {
        let error = check_subscription_cap(ExchangeId::LseFx, 2, 15, Some(16))
            .unwrap_err()
            .to_string();

        assert!(error.contains("2 symbols"), "{error}");
        assert!(error.contains("already holds"), "{error}");
        assert!(error.contains("shared by every stream"), "{error}");
        assert!(check_subscription_cap(ExchangeId::LseFx, 1, 15, Some(16)).is_ok());
    }

    #[test]
    fn a_batch_within_the_cap_is_accepted() {
        let requested = markets(&["EUR/USD", "GBP/USD"]);
        assert!(check_subscription_cap(ExchangeId::LseFx, requested.len(), 0, Some(2)).is_ok());
    }

    #[test]
    fn a_batch_over_the_cap_is_rejected_before_it_is_sent() {
        let requested = markets(&["EUR/USD", "GBP/USD", "XAU/USD"]);
        let error = check_subscription_cap(ExchangeId::LseFx, requested.len(), 0, Some(2))
            .unwrap_err()
            .to_string();

        assert!(error.contains("at most 2"), "{error}");
    }

    /// Refusing a batch because the cap could not be read would break any tier whose cap this
    /// integration does not recognise, and the provider still rejects an over-subscription itself.
    #[test]
    fn an_unreported_cap_does_not_reject_the_batch() {
        let requested = markets(&["EUR/USD"]);
        assert!(check_subscription_cap(ExchangeId::LseFx, requested.len(), 0, None).is_ok());
    }

    #[test]
    fn an_offered_symbol_passes_the_guard() {
        let frame = authenticated(&[("EUR/USD", Some("Forex"))], Some(16));
        let requested = markets(&["EUR/USD"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseFx,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    /// The failure this guard exists for: the provider confirms a symbol it does not offer, never
    /// ticks it, and holds the slot for the life of the connection.
    #[test]
    fn a_symbol_the_provider_does_not_offer_fails_the_batch() {
        let frame = authenticated(&[("EUR/USD", Some("Forex"))], Some(16));
        let requested = markets(&["EUR/USD", "NOPE_XYZ"]);

        let error = check_symbols_are_offered(
            ExchangeId::LseFx,
            &requested,
            &OfferedSymbols::new(frame.symbols),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("NOPE_XYZ"), "{error}");
    }

    /// The same symbol the test above rejects, and the list it was checked against removed. There
    /// is then nothing to check, so the guard degrades to a warning rather than failing a batch it
    /// cannot judge — refusing would break every caller the moment the provider stopped publishing
    /// its catalog in the handshake.
    ///
    /// This branch is why the live canary asserts a rejection instead of trusting the guard: pinned
    /// only by this test, the degradation is silent, and a provider that quietly dropped the list
    /// would leave the guard passing everything forever.
    #[test]
    fn an_absent_symbol_list_degrades_to_a_warning_rather_than_failing_the_batch() {
        let frame = authenticated(&[], Some(16));
        let requested = markets(&["NOPE_XYZ"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseFx,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    #[test]
    fn a_contradicting_category_fails_the_batch() {
        let frame = authenticated(&[("AAPL", Some("Stocks"))], Some(16));
        let requested = markets(&["AAPL"]);

        let error = check_symbols_are_offered(
            ExchangeId::LseFx,
            &requested,
            &OfferedSymbols::new(frame.symbols),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("AAPL is Stocks"), "{error}");
    }

    /// The same rule where the labels are *complete*, which is the case a symbol-shaped reading of
    /// "only cross-check what we recognise" would leave out.
    ///
    /// A label is evidence only if some dataset is known by it, whether or not this exchange's own
    /// expectation has gaps. Restricting the leniency to the partially-labelled exchanges would
    /// leave the same defect standing here in a slower form: the provider renaming `Forex` makes
    /// this expectation complete but *stale*, and every correctly-requested `LseFx` batch then
    /// fails on a label that is simply newer than the table.
    #[test]
    fn an_unrecognised_label_is_not_a_contradiction_even_where_the_labels_are_complete() {
        let expected = categories(ExchangeId::LseFx);
        assert_eq!(
            expected,
            ["Forex"],
            "this exchange's expectation is complete, which is the point: {expected:?}"
        );

        let frame = authenticated(&[("EUR/USD", Some("FX Majors"))], Some(16));
        let requested = markets(&["EUR/USD"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseFx,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    /// Roughly half the published entries carry no category, so absence must never be a mismatch.
    #[test]
    fn a_missing_category_is_not_a_contradiction() {
        let frame = authenticated(&[("EUR/USD", None)], Some(16));
        let requested = markets(&["EUR/USD"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseFx,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    /// Datasets the provider publishes no category for must not reject the categories it does
    /// publish — there is nothing to compare against.
    #[test]
    fn a_dataset_with_no_published_category_accepts_whatever_is_reported() {
        assert!(categories(ExchangeId::LseFutures).is_empty());

        let frame = authenticated(&[("SP500.F", Some("Anything"))], Some(16));
        let requested = markets(&["SP500.F"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseFutures,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    /// A label the provider starts publishing — `Volatility`, say, on a series it labels nothing
    /// today — must not read as "this symbol belongs to a different connector" and fail the batch:
    /// the published list moved by hundreds of entries in a week when measured, and this is what a
    /// correct subscription would meet.
    #[test]
    fn a_label_no_dataset_is_known_by_is_not_a_contradiction() {
        let expected = categories(ExchangeId::LseCfd);
        assert!(expected.contains(&"Indices"), "{expected:?}");
        assert!(
            !expected.contains(&"Volatility"),
            "the expectation is partial by construction: {expected:?}"
        );

        let frame = authenticated(&[("VIX/USD", Some("Volatility"))], Some(16));
        let requested = markets(&["VIX/USD"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseCfd,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    /// The other half of the same rule: a label we recognise as belonging elsewhere still fails,
    /// because that is evidence the symbol is on a different dataset.
    #[test]
    fn a_label_belonging_to_another_dataset_still_fails_the_batch() {
        let frame = authenticated(&[("AAPL", Some("Stocks"))], Some(16));
        let requested = markets(&["AAPL"]);

        let error = check_symbols_are_offered(
            ExchangeId::LseCfd,
            &requested,
            &OfferedSymbols::new(frame.symbols),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("AAPL is Stocks"), "{error}");
    }

    /// Equities and ETFs share one identifier, so both categories must satisfy it.
    #[test]
    fn stocks_and_etfs_both_satisfy_the_equities_identifier() {
        let expected = categories(ExchangeId::LseEquities);
        assert!(expected.contains(&"Stocks"), "{expected:?}");
        assert!(expected.contains(&"ETFs"), "{expected:?}");

        let frame = authenticated(&[("AAPL", Some("Stocks")), ("SPY", Some("ETFs"))], Some(16));
        let requested = markets(&["AAPL", "SPY"]);

        assert!(
            check_symbols_are_offered(
                ExchangeId::LseEquities,
                &requested,
                &OfferedSymbols::new(frame.symbols)
            )
            .is_ok()
        );
    }

    /// The server opens with a `welcome` frame before the key is ever sent, so treating any frame
    /// as the answer would report success without authenticating.
    #[test]
    fn the_welcome_frame_is_not_mistaken_for_an_auth_response() {
        let welcome = r#"{"type":"welcome","message":"hello","symbols_available":8516}"#;
        assert!(read_auth_frame(welcome).is_none());
    }

    #[test]
    fn an_auth_response_yields_the_symbol_list_and_the_cap() {
        let input = r#"{"type":"authenticated","tier":"registered","key_type":"main",
            "max_subscriptions":16,"symbols":[
                {"symbol":"BTC/USD","name":"Bitcoin","category":"Crypto"},
                {"symbol":"ES.F"}
            ]}"#;
        let frame = read_auth_frame(input).unwrap().unwrap();

        assert_eq!(frame.tier.as_deref(), Some("registered"));
        assert_eq!(frame.max_subscriptions, Some(16));
        assert_eq!(frame.symbols.len(), 2);
        assert_eq!(frame.symbols[1].symbol, "ES.F");
        assert!(frame.symbols[1].name.is_none());
        assert!(frame.symbols[1].category.is_none());
    }

    #[test]
    fn a_rejected_key_is_reported_rather_than_awaited() {
        let input = r#"{"type":"error","code":"INVALID_KEY","message":"invalid api key"}"#;
        let error = read_auth_frame(input).unwrap().unwrap_err().to_string();

        assert!(error.contains("INVALID_KEY"), "{error}");
    }

    /// The handshake frame is reachable from tracing fields, and the real list runs to thousands of
    /// entries.
    #[test]
    fn the_auth_frame_summarises_its_symbol_list_when_printed() {
        let frame = authenticated(&[("BTC/USD", Some("Crypto")), ("ETH/USD", None)], Some(16));
        let printed = format!("{frame:?}");

        assert!(printed.contains("<2 offered>"), "{printed}");
        assert!(!printed.contains("BTC/USD"), "{printed}");
    }

    /// A refused second connection names the provider's code, and is typed so a caller can tell
    /// it from a rejected key without reading the message.
    #[test]
    fn a_connection_over_the_keys_limit_is_a_typed_refusal() {
        let input = r#"{"type":"error","code":"TOO_MANY_CONNECTIONS",
            "message":"Max 1 concurrent websocket connection(s) for this API key",
            "max_connections":1,"open_connections":1}"#;

        match read_auth_frame(input).unwrap() {
            Err(SocketError::ConnectionLimit(message)) => {
                assert!(message.contains("TOO_MANY_CONNECTIONS"), "{message}");
                assert!(message.contains("clones of one subscriber"), "{message}");
            }
            other => panic!("expected a connection limit, got {other:?}"),
        }
    }

    #[test]
    fn every_connector_expects_only_categories_the_provider_publishes() {
        // A category expectation the provider never publishes would make the cross-check reject
        // nothing on that connector while reading as if it guarded it.
        for exchange in [
            ExchangeId::LseFx,
            ExchangeId::LseCrypto,
            ExchangeId::LseEquities,
            ExchangeId::LseUkEquities,
            ExchangeId::LseEuEquities,
            ExchangeId::LseCaEquities,
            ExchangeId::LseFutures,
            ExchangeId::LseCfd,
            ExchangeId::LseOptions,
        ] {
            for category in categories(exchange) {
                assert!(
                    market::CATEGORIES.contains(category),
                    "{exchange} expects an unpublished category {category:?}",
                );
            }
        }
    }

    #[test]
    fn unrelated_connectors_do_not_share_category_expectations() {
        assert_eq!(categories(ExchangeId::LseFx), ["Forex"]);
        assert_eq!(categories(ExchangeId::LseCrypto), ["Crypto"]);
        assert!(!categories(ExchangeId::LseCfd).contains(&"Forex"));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod connect_timeout_tests {
    use super::*;
    use crate::{
        exchange::lse::LseCrypto, subscription::trade::PublicTrades,
        test_support::stalling_websocket_url,
    };
    use rustrade_instrument::instrument::market_data::{
        MarketDataInstrument, kind::MarketDataInstrumentKind,
    };

    #[tokio::test(start_paused = true)]
    async fn a_connect_that_never_completes_fails_after_the_connectors_connect_timeout() {
        let subscription: Subscription<LseCrypto, MarketDataInstrument, PublicTrades> =
            Subscription::from((
                LseCrypto::default(),
                "btc",
                "usd",
                MarketDataInstrumentKind::Spot,
                PublicTrades,
            ));
        let started = tokio::time::Instant::now();

        let result = LseSubscriber::new(LseCredentials::new("key"))
            .with_endpoint(
                ExchangeId::LseCrypto,
                Url::parse(stalling_websocket_url()).unwrap(),
            )
            .unwrap()
            .subscribe(&[subscription])
            .await;

        let timeout = <LseCrypto as Connector>::connect_timeout();
        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), timeout);
    }

    const THREE_SECONDS: std::time::Duration = std::time::Duration::from_secs(3);

    #[tokio::test(start_paused = true)]
    async fn a_connect_that_never_completes_fails_after_the_network_options_connect_timeout() {
        let subscription: Subscription<LseCrypto, MarketDataInstrument, PublicTrades> =
            Subscription::from((
                LseCrypto::default(),
                "btc",
                "usd",
                MarketDataInstrumentKind::Spot,
                PublicTrades,
            ));
        let started = tokio::time::Instant::now();

        let result = LseSubscriber::new(LseCredentials::new("key"))
            .with_network(NetworkOptions::default().with_connect_timeout(THREE_SECONDS))
            .with_endpoint(
                ExchangeId::LseCrypto,
                Url::parse(stalling_websocket_url()).unwrap(),
            )
            .unwrap()
            .subscribe(&[subscription])
            .await;

        let timeout = THREE_SECONDS;
        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), timeout);
    }

    #[test]
    fn with_network_leaves_a_clone_made_before_it_on_its_own_connections() {
        let subscriber = LseSubscriber::new(LseCredentials::new("key"));
        let before = subscriber.clone();

        let networked =
            subscriber.with_network(NetworkOptions::default().with_connect_timeout(THREE_SECONDS));

        assert_eq!(networked.network().connect_timeout(), Some(THREE_SECONDS));
        assert_eq!(networked.connection_handles(), 1);
        assert_eq!(before.network().connect_timeout(), None);
    }
}
