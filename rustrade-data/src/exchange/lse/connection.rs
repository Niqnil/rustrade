//! One WebSocket per socket per API key, shared by every stream a subscriber and its clones open
//! on that socket.
//!
//! # Why the connection is shared
//! The provider allows a key one connection per socket — a second is refused with
//! `TOO_MANY_CONNECTIONS` and closed — and that one connection serves every market, subscription
//! kind and option underlying on the socket against one subscription cap. A socket per stream could
//! therefore never run two streams on one socket.
//!
//! # Shape
//! An actor task owns each connection, one per socket URL a subscriber's streams use. Each stream a
//! [`LseSubscriber`](super::live::LseSubscriber) opens *attaches* to its socket's connection and is
//! handed an [`LseAttachment`]: the raw frames for its own symbols, which it parses exactly as it
//! would parse a socket of its own. The actor reads only what routing needs — a frame's `type` and
//! `symbol` — and forwards the frame itself, a reference-counted clone, so each stream's decoder
//! stays the only full parse.
//!
//! - **Connect lazily, close when idle.** A connection opens on the first attach to its socket and
//!   closes once no stream remains attached.
//! - **Subscribe once per symbol.** A symbol or option underlying the connection already holds is
//!   not sent again: the attach is confirmed at once, and its frames fan out to every stream
//!   holding it. One symbol served to two connectors or two kinds costs one slot.
//! - **Unsubscribe on the last detach.** Dropping an attachment frees every symbol and underlying
//!   no other stream holds.
//! - **One subscribe handshake at a time.** Attaches are serialised, so a rejection naming no
//!   symbol (`LIMIT_REACHED`) belongs to the attach in flight and fails it. One arriving outside a
//!   handshake is logged once, by the connection. A detach waits for the handshake in flight too,
//!   so a dropped stream's symbols stay subscribed until that handshake ends; frames keep flowing
//!   to every attached stream meanwhile.
//! - **Every guard is per attach, and the cap is per connection.** The offered-symbol check runs
//!   against each attach's own batch, before anything is sent; the subscription cap is checked
//!   against everything the connection would then hold, because every stream sharing it draws on
//!   the same slots. Each socket's connection has a cap of its own.
//! - **Kept alive by the client's own message.** The connection sends `{"action":"ping"}` every
//!   [`KEEPALIVE`]: the London socket closes a connection after ten minutes without a client
//!   message however its own pings are answered. A connection that delivers nothing, not even the
//!   `pong`, between one ping and the next is treated as lost.
//!
//! # Reconnect
//! Every stream on the connection **ends together** when it is lost, and each is re-initialised by
//! the usual reconnect wrapper. The first to re-attach reconnects and re-subscribes everything the
//! lost connection held; the rest re-attach to that one reconnect. The provider replays nothing, so
//! what was sent while disconnected is not recovered.
//!
//! A stream keeps its place for [`REATTACH_GRACE`] after the connection is lost. Frames for a
//! stream that has not re-attached yet are held until then, and discarded with a warning if it has
//! not; its symbols are then released. A stream dropped while the connection was down is forgotten
//! the same way, so no later reconnect re-subscribes its symbols. The grace runs from the loss, and
//! a reconnect that fails does not extend it.
//!
//! A close by the provider is reported with its code and reason, such as `1008 too many
//! connections` or `1000 Idle timeout`.
//!
//! # Sharing is by clone, and only by clone
//! Clones of one subscriber share its connections. Two subscribers built separately for one key
//! open two connections to a socket, and the provider refuses the second — visibly, as
//! [`SocketError::ConnectionLimit`], which is left to surface rather than papered over by a
//! process-wide registry.

pub use crate::subscriber::shared::REATTACH_GRACE;

use super::{
    live::{
        LseCredentials, OfferedSymbols, authenticate, check_subscription_cap,
        check_symbols_are_offered, subscribe_message, subscribe_options_message,
        unsubscribe_message, unsubscribe_options_message,
    },
    subscription::LseSubResponse,
};
use crate::exchange::osi;
use crate::subscriber::shared::{
    self, AttachId, Attachment, Batch, Connections, Frame, Handshake, Protocol, Registry,
};
use crate::subscriber::shared_stream::{SharedTransport, sealed};
use futures::Stream;
use rustrade_instrument::exchange::ExchangeId;
use rustrade_integration::{
    Validator,
    error::SocketError,
    protocol::{
        network::NetworkOptions,
        websocket::{WebSocket, WsError, WsMessage, connect_with},
    },
};
use serde::Deserialize;
use serde_json::json;
use smol_str::SmolStr;
use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tracing::{debug, warn};
use url::Url;

/// How often each connection sends the provider `{"action":"ping"}`.
///
/// Well inside the London socket's ten-minute idle close, and short enough that a connection gone
/// silent is noticed within two minutes.
pub const KEEPALIVE: Duration = Duration::from_secs(60);

/// What one subscribe occupies on the socket: one slot of the connection's shared cap.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub(super) enum Slot {
    Symbol(SmolStr),
    Underlying(SmolStr),
}

impl Slot {
    fn subscribe(&self) -> WsMessage {
        match self {
            Self::Symbol(symbol) => subscribe_message(symbol),
            Self::Underlying(underlying) => subscribe_options_message(underlying),
        }
    }

    fn unsubscribe(&self) -> WsMessage {
        match self {
            Self::Symbol(symbol) => unsubscribe_message(symbol),
            Self::Underlying(underlying) => unsubscribe_options_message(underlying),
        }
    }
}

/// The London Strategic Edge side of a shared connection.
#[derive(Debug)]
pub(super) struct Lse;

/// The handle an `LseSubscriber` and its clones share: the way into each socket's connection task.
#[derive(Debug)]
pub(super) struct LseConnection(Connections<Lse>);

impl LseConnection {
    pub(super) fn new(credentials: LseCredentials, network: NetworkOptions) -> Self {
        Self(Connections::new(credentials, network))
    }

    pub(super) fn credentials(&self) -> &LseCredentials {
        self.0.credentials()
    }

    pub(super) fn network(&self) -> &NetworkOptions {
        self.0.network()
    }

    /// Attach one stream's batch to its socket's connection, connecting first if nothing is
    /// attached.
    pub(super) async fn attach(
        &self,
        request: AttachRequest,
    ) -> Result<LseAttachment, SocketError> {
        self.0.attach(request.into()).await.map(LseAttachment)
    }
}

/// One stream's batch, as the connection needs it.
#[derive(Debug)]
pub(super) struct AttachRequest {
    pub(super) exchange: ExchangeId,
    /// The socket: the connector's own, or the one the subscriber put in its place.
    pub(super) url: Url,
    /// [`SubscriptionKind::as_str`](crate::subscription::SubscriptionKind::as_str) of the batch.
    pub(super) kind: &'static str,
    /// The distinct symbols requested, in request order. Option contracts on the options dataset.
    pub(super) markets: Vec<SmolStr>,
    /// The distinct option underlyings, on the options dataset only.
    pub(super) underlyings: Option<Vec<SmolStr>>,
    pub(super) timeout: Duration,
    pub(super) connect_timeout: Duration,
}

impl From<AttachRequest> for shared::AttachRequest<Lse> {
    fn from(request: AttachRequest) -> Self {
        let AttachRequest {
            exchange,
            url,
            kind,
            markets,
            underlyings,
            timeout,
            connect_timeout,
        } = request;

        let per_underlying = underlyings.is_some();
        let slots = match underlyings {
            Some(underlyings) => underlyings.into_iter().map(Slot::Underlying).collect(),
            None => markets.iter().cloned().map(Slot::Symbol).collect(),
        };

        Self {
            exchange,
            url,
            kind,
            slots,
            timeout,
            connect_timeout,
            batch: LseBatch {
                markets,
                per_underlying,
            },
        }
    }
}

/// What a London Strategic Edge registration keeps beyond its exchange, kind and slots.
#[derive(Debug)]
pub(super) struct LseBatch {
    /// The symbols requested, in request order: option contracts on the options dataset.
    markets: Vec<SmolStr>,
    /// Whether the batch subscribes per option underlying rather than per symbol.
    per_underlying: bool,
}

impl Batch for LseBatch {
    /// Equal markets. They tell two option batches on the same underlyings apart.
    fn is_same_stream(&self, other: &Self) -> bool {
        self.markets == other.markets
    }
}

/// What the `authenticated` frame said about the socket.
pub(super) struct Session {
    offered: OfferedSymbols,
    max_subscriptions: Option<u32>,
}

/// Waits for one confirmation per subscribe sent.
#[derive(Debug)]
pub(super) struct Confirmations {
    expected: usize,
    confirmed: usize,
}

impl Handshake<LseSubResponse> for Confirmations {
    fn is_settled(&self) -> bool {
        self.confirmed >= self.expected
    }

    fn observe(&mut self, response: LseSubResponse) {
        self.confirmed += 1;
        debug!(
            confirmed = self.confirmed,
            expected = self.expected,
            ?response,
            "London Strategic Edge confirmation"
        );
    }

    fn timed_out(&self, timeout: Duration) -> String {
        format!(
            "subscription validation timeout reached: {timeout:?}; {} of {} subscriptions confirmed",
            self.confirmed, self.expected
        )
    }
}

/// Reads `frame` as the shared London Strategic Edge connection reads each frame it receives, with
/// no stream attached, so nothing is delivered: the routing parse alone.
///
/// For this crate's benchmarks, which time it against a stream's own parse of the same frame. Not
/// part of the public API: it may change or go without notice.
#[doc(hidden)]
pub fn read_unrouted(frame: &WsMessage) {
    let _ = Lse::read(&mut Registry::default(), frame);
}

impl Protocol for Lse {
    const NAME: &'static str = "London Strategic Edge";
    // The provider allows a key one connection per socket, and each socket streams its own markets.
    const CONNECTION_PER_ENDPOINT: bool = true;
    // Each slot is its own subscribe, so a refusal says nothing of those sent before it.
    const REFUSAL_IS_ATOMIC: bool = false;
    const KEEPALIVE: Option<Duration> = Some(KEEPALIVE);
    const DISCARDED_ON_LOSS: &'static str = ". The provider replays nothing, so the stream never \
        receives them";

    type Credentials = LseCredentials;
    type Slot = Slot;
    type Batch = LseBatch;
    type Session = Session;
    type Answer = LseSubResponse;
    type Handshake = Confirmations;

    async fn connect(
        credentials: &LseCredentials,
        url: &Url,
        network: &NetworkOptions,
    ) -> Result<(WebSocket, Session), SocketError> {
        let mut websocket = connect_with(url.clone(), network).await?;
        let authenticated = authenticate(&mut websocket, credentials).await?;
        debug!(
            %url,
            tier = ?authenticated.tier,
            offered = authenticated.symbols.len(),
            "authenticated to London Strategic Edge WebSocket",
        );

        Ok((
            websocket,
            Session {
                offered: OfferedSymbols::new(authenticated.symbols),
                max_subscriptions: authenticated.max_subscriptions,
            },
        ))
    }

    fn check(
        request: &shared::AttachRequest<Self>,
        session: &Session,
        registry: &Registry<Self>,
    ) -> Result<(), SocketError> {
        // The offered-symbol list does not hold every underlying that has options, and an
        // underlying without them is rejected by name rather than confirmed - see `LseOptions`.
        if !request.batch.per_underlying {
            check_symbols_are_offered(request.exchange, &request.batch.markets, &session.offered)?;
        }

        let added = request
            .slots
            .iter()
            .filter(|slot| !registry.holds(slot))
            .count();

        check_subscription_cap(
            request.exchange,
            added,
            registry.held(),
            session.max_subscriptions,
        )
    }

    fn subscribe(
        _registry: &mut Registry<Self>,
        _id: AttachId,
        sending: &[Slot],
    ) -> (Vec<WsMessage>, Confirmations) {
        (
            sending.iter().map(Slot::subscribe).collect(),
            Confirmations {
                expected: sending.len(),
                confirmed: 0,
            },
        )
    }

    /// Answered by an `unsubscribed` frame, which no handshake could mistake for a confirmation.
    fn release(slots: &[Slot]) -> (Vec<WsMessage>, Option<Confirmations>) {
        (slots.iter().map(Slot::unsubscribe).collect(), None)
    }

    fn read(registry: &mut Registry<Self>, message: &WsMessage) -> Frame<LseSubResponse> {
        match classify(message) {
            Classified::Route(symbol) => {
                route(registry, symbol, message);
                Frame::Answers(Vec::new())
            }
            Classified::Answer(answer) => Frame::Answers(vec![answer]),
            Classified::Closed(cause) => Frame::Closed(cause),
            Classified::Ignored => Frame::Answers(Vec::new()),
        }
    }

    /// Prefix an in-handshake rejection with what the stream cannot see: its cap is shared.
    fn refused(error: SocketError) -> SocketError {
        match error {
            SocketError::Subscribe(message) => SocketError::Subscribe(format!(
                "{message} (the connection and its subscription cap are shared by every stream \
                 opened on this socket by this subscriber and its clones)"
            )),
            other => other,
        }
    }

    /// The provider's own ping: the London socket counts only a client's messages, not its answers
    /// to the socket's pings, as the client being there.
    fn ping() -> WsMessage {
        WsMessage::text(json!({ "action": "ping" }).to_string())
    }
}

/// One stream's view of the shared London Strategic Edge connection to its socket.
///
/// A stream of the raw frames addressed to the stream's own symbols, in the order the socket
/// delivered them, so it is parsed exactly as a socket of the stream's own would be. It ends when
/// the connection is lost, which is what drives the stream's reconnect.
///
/// Dropping it detaches the stream: every symbol no other stream holds is unsubscribed, and the
/// connection closes once nothing remains attached.
///
/// # Keep it drained
/// The queue behind it is unbounded. The connection reads the one socket for every stream sharing
/// it, so it never waits for a slow one — that would stall the rest — and a stream it serves is
/// not back-pressured the way a socket of its own would be. Frames for a stream that stops being
/// polled accumulate in memory until it is polled again or dropped.
///
/// See [`connection`](self) for how the connection is shared.
#[derive(Debug)]
pub struct LseAttachment(Attachment<Lse>);

impl Stream for LseAttachment {
    type Item = Result<WsMessage, WsError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.0).poll_next(cx)
    }
}

impl sealed::Sealed for LseAttachment {}

impl SharedTransport for LseAttachment {}

/// Deliver one frame to every registration holding `symbol`.
///
/// An exact symbol reaches plain subscriptions; an option contract reaches the options
/// subscriptions holding its underlying.
fn route(registry: &mut Registry<Lse>, symbol: SmolStr, frame: &WsMessage) {
    let slot = Slot::Symbol(symbol);
    let Slot::Symbol(symbol) = &slot else {
        return;
    };

    if registry.route(&slot, |_| true, frame) {
        return;
    }

    // An underlying is short enough to be held inline, so this allocates nothing.
    if let Some(underlying) = osi::root(symbol)
        && registry.route(&Slot::Underlying(SmolStr::new(underlying)), |_| true, frame)
    {
        return;
    }

    // Normal for a moment after an unsubscribe, while frames already in flight arrive.
    debug!(
        %symbol,
        "London Strategic Edge frame for a symbol no stream holds"
    );
}

/// The part of a frame routing reads.
///
/// Short strings deserialise inline — a symbol, an OSI contract and a frame type all fit — so this
/// allocates nothing on the per-frame path, whether or not the provider escapes a character.
#[derive(Deserialize)]
struct Envelope {
    #[serde(rename = "type", default)]
    kind: Option<SmolStr>,
    #[serde(default)]
    symbol: Option<SmolStr>,
}

enum Classified {
    Route(SmolStr),
    Answer(Result<LseSubResponse, SocketError>),
    Closed(String),
    Ignored,
}

/// Why the provider closed the connection, as its close frame gives it (`1008 too many
/// connections`), or `None` if `message` is not a close.
pub(super) fn close_cause(message: &WsMessage) -> Option<String> {
    match message {
        WsMessage::Close(Some(frame)) => {
            Some(format!("{} {}", u16::from(frame.code), frame.reason))
        }
        WsMessage::Close(None) => Some("no close code".to_owned()),
        _ => None,
    }
}

fn classify(message: &WsMessage) -> Classified {
    if let Some(cause) = close_cause(message) {
        return Classified::Closed(format!("closed by the provider: {cause}"));
    }

    let text = match message {
        WsMessage::Text(text) => text.as_str(),
        WsMessage::Binary(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => text,
            Err(_) => {
                warn!(
                    len = bytes.len(),
                    "London Strategic Edge sent a binary frame that is not UTF-8; ignored"
                );
                return Classified::Ignored;
            }
        },
        // Pings are answered by the socket itself, and a close is handled above.
        _ => return Classified::Ignored,
    };

    let envelope = match serde_json::from_str::<Envelope>(text) {
        Ok(envelope) => envelope,
        Err(error) => {
            warn!(
                %error,
                frame = %text.chars().take(200).collect::<String>(),
                "London Strategic Edge sent a frame that is not a JSON object; ignored",
            );
            return Classified::Ignored;
        }
    };

    match (envelope.kind.as_deref(), envelope.symbol) {
        (Some("subscribed" | "options_subscribed" | "error"), _) => Classified::Answer(
            serde_json::from_str::<LseSubResponse>(text)
                .map_err(|error| SocketError::Deserialise {
                    error,
                    payload: text.to_owned(),
                })
                .and_then(Validator::validate),
        ),
        // The answer to an unsubscribe, which nothing awaits.
        (Some("unsubscribed" | "options_unsubscribed"), _) => {
            debug!(
                frame = text,
                "London Strategic Edge released a subscription"
            );
            Classified::Ignored
        }
        (_, Some(symbol)) => Classified::Route(symbol),
        // `pong`, `welcome` and anything else naming no symbol: reading it is all the keepalive
        // needs.
        (kind, None) => {
            debug!(?kind, "London Strategic Edge control frame");
            Classified::Ignored
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::subscription::{SubscriptionKind, book::OrderBooksL1, trade::PublicTrades};
    use tokio::sync::mpsc;
    use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

    const TRADES: &str = "public_trades";

    fn text(value: serde_json::Value) -> WsMessage {
        WsMessage::text(value.to_string())
    }

    fn request(exchange: ExchangeId, kind: &'static str, markets: &[&str]) -> AttachRequest {
        AttachRequest {
            exchange,
            url: Url::parse("ws://127.0.0.1:1").unwrap(),
            kind,
            markets: markets.iter().map(SmolStr::new).collect(),
            underlyings: None,
            timeout: Duration::from_secs(1),
            connect_timeout: Duration::from_secs(1),
        }
    }

    fn options_request(contracts: &[&str], underlyings: &[&str]) -> AttachRequest {
        AttachRequest {
            underlyings: Some(underlyings.iter().map(SmolStr::new).collect()),
            ..request(ExchangeId::LseOptions, TRADES, contracts)
        }
    }

    fn live(
        registry: &mut Registry<Lse>,
        request: AttachRequest,
    ) -> (AttachId, mpsc::UnboundedReceiver<WsMessage>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (registry.insert_live(request.into(), tx), rx)
    }

    fn drain(rx: &mut mpsc::UnboundedReceiver<WsMessage>) -> Vec<WsMessage> {
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    fn symbol(name: &str) -> Slot {
        Slot::Symbol(SmolStr::new(name))
    }

    /// Route one frame exactly as the connection task does.
    fn deliver(registry: &mut Registry<Lse>, frame: &WsMessage) {
        let answers = match Lse::read(registry, frame) {
            Frame::Answers(answers) => answers,
            Frame::Closed(cause) => panic!("expected a routed frame, got a close: {cause}"),
        };
        assert!(answers.is_empty(), "expected a routed frame, got answers");
    }

    #[test]
    fn a_symbol_held_by_two_streams_is_one_slot_and_reaches_both() {
        let mut registry = Registry::default();
        let (_, mut trades) = live(
            &mut registry,
            request(ExchangeId::LseCrypto, TRADES, &["BTC/USD"]),
        );
        let (_, mut books) = live(
            &mut registry,
            request(
                ExchangeId::LseCrypto,
                OrderBooksL1.as_str(),
                &["BTC/USD", "ETH/USD"],
            ),
        );

        assert_eq!(registry.held(), 2);

        let frame = text(serde_json::json!({"type": "tick", "symbol": "BTC/USD"}));
        deliver(&mut registry, &frame);

        assert_eq!(drain(&mut trades), std::slice::from_ref(&frame));
        assert_eq!(drain(&mut books), [frame]);
    }

    #[test]
    fn an_option_contract_reaches_the_streams_holding_its_underlying() {
        let mut registry = Registry::default();
        let (_, mut options) = live(
            &mut registry,
            options_request(&["SPY260930C00700000"], &["SPY"]),
        );
        let (_, mut equities) = live(
            &mut registry,
            request(ExchangeId::LseEquities, TRADES, &["SPY"]),
        );

        let contract = text(serde_json::json!({"symbol": "SPY260930C00701000"}));
        let share = text(serde_json::json!({"symbol": "SPY"}));
        deliver(&mut registry, &contract);
        deliver(&mut registry, &share);

        assert_eq!(drain(&mut options), [contract]);
        assert_eq!(drain(&mut equities), [share]);
    }

    #[test]
    fn two_option_batches_on_one_underlying_are_different_streams() {
        let held = || options_request(&["SPY260930C00700000"], &["SPY"]).into();
        let other: shared::AttachRequest<Lse> =
            options_request(&["SPY260930P00600000"], &["SPY"]).into();

        let registration: shared::AttachRequest<Lse> = held();
        assert!(registration.batch.is_same_stream(&held().batch));
        assert!(!registration.batch.is_same_stream(&other.batch));
    }

    #[test]
    fn frames_are_classified_by_their_routing_key_alone() {
        let classify_json = |value: serde_json::Value| classify(&text(value));

        assert!(matches!(
            classify_json(serde_json::json!({"type": "tick", "symbol": "BTC/USD", "price": 1.0})),
            Classified::Route(symbol) if symbol == "BTC/USD"
        ));
        assert!(matches!(
            classify_json(
                serde_json::json!({"type": "subscribed", "symbol": "BTC/USD",
                "message": "Already subscribed"})
            ),
            Classified::Answer(Ok(_))
        ));
        assert!(matches!(
            classify_json(serde_json::json!({"type": "options_subscribed", "underlying": "SPY"})),
            Classified::Answer(Ok(_))
        ));
        assert!(matches!(
            classify_json(serde_json::json!({"type": "error", "code": "LIMIT_REACHED"})),
            Classified::Answer(Err(_))
        ));
        assert!(matches!(
            classify_json(serde_json::json!({"type": "unsubscribed", "symbol": "BTC/USD"})),
            Classified::Ignored
        ));
        assert!(matches!(
            classify_json(serde_json::json!({"type": "welcome"})),
            Classified::Ignored
        ));
        assert!(matches!(
            classify_json(serde_json::json!({"type": "pong", "ts": 1_795_869_350})),
            Classified::Ignored
        ));
    }

    /// A frame sent as binary is read as the UTF-8 text it carries, and one that is not UTF-8 is
    /// dropped rather than misread.
    #[test]
    fn a_binary_frame_is_read_as_its_text() {
        let tick = serde_json::json!({"type": "tick", "symbol": "BTC/USD", "price": 1.0});

        assert!(matches!(
            classify(&WsMessage::Binary(tick.to_string().into_bytes().into())),
            Classified::Route(symbol) if symbol == "BTC/USD"
        ));
        assert!(matches!(
            classify(&WsMessage::Binary(vec![0xff, 0xfe].into())),
            Classified::Ignored
        ));
    }

    /// The close code and reason are what tell a refused connection, a revoked key and an idle
    /// timeout apart, so the cause carries both rather than a debug print of the frame.
    #[test]
    fn a_close_is_reported_with_its_code_and_reason() {
        let close = |code: u16, reason: &str| {
            classify(&WsMessage::Close(Some(CloseFrame {
                code: CloseCode::from(code),
                reason: reason.into(),
            })))
        };

        let refused = "closed by the provider: 1008 too many connections";
        assert!(matches!(
            close(1008, "too many connections"),
            Classified::Closed(cause) if cause == refused
        ));
        assert!(matches!(
            close(1000, "Idle timeout"),
            Classified::Closed(cause) if cause == "closed by the provider: 1000 Idle timeout"
        ));
        assert!(matches!(
            classify(&WsMessage::Close(None)),
            Classified::Closed(cause) if cause.contains("no close code")
        ));
    }

    /// The London socket counts only a client's own messages as it being there, so the keepalive
    /// is the provider's `ping` action rather than a WebSocket ping frame.
    #[test]
    fn the_keepalive_is_the_providers_own_ping() {
        assert_eq!(Lse::KEEPALIVE, Some(KEEPALIVE));
        assert_eq!(Lse::ping(), text(serde_json::json!({"action": "ping"})));
    }

    #[test]
    fn a_handshake_settles_once_every_subscribe_sent_is_confirmed() {
        let mut registry = Registry::default();
        let (id, _rx) = live(
            &mut registry,
            request(ExchangeId::LseCrypto, TRADES, &["BTC/USD", "ETH/USD"]),
        );
        let sending = [symbol("BTC/USD"), symbol("ETH/USD")];

        let (messages, mut handshake) = Lse::subscribe(&mut registry, id, &sending);
        assert_eq!(
            messages,
            [
                text(serde_json::json!({"action": "subscribe", "symbol": "BTC/USD"})),
                text(serde_json::json!({"action": "subscribe", "symbol": "ETH/USD"})),
            ]
        );

        let confirmation = || {
            let frame = text(serde_json::json!({"type": "subscribed", "symbol": "BTC/USD"}));
            match classify(&frame) {
                Classified::Answer(answer) => answer.unwrap(),
                _ => panic!("expected an answer"),
            }
        };

        assert!(!handshake.is_settled());
        handshake.observe(confirmation());
        assert!(!handshake.is_settled());
        assert!(
            handshake
                .timed_out(Duration::from_secs(1))
                .ends_with("1 of 2 subscriptions confirmed")
        );
        handshake.observe(confirmation());
        assert!(handshake.is_settled());

        let (nothing, handshake) = Lse::subscribe(&mut registry, id, &[]);
        assert!(nothing.is_empty());
        assert!(
            handshake.is_settled(),
            "an attach sending nothing waits for nothing"
        );
    }

    #[test]
    fn the_symbol_a_slot_occupies_is_released_with_the_matching_unsubscribe() {
        let (messages, handshake) =
            Lse::release(&[symbol("BTC/USD"), Slot::Underlying("SPY".into())]);

        assert_eq!(
            messages,
            [
                text(serde_json::json!({"action": "unsubscribe", "symbol": "BTC/USD"})),
                text(serde_json::json!({"action": "unsubscribe_options", "underlying": "SPY"})),
            ]
        );
        assert!(handshake.is_none(), "an unsubscribe is not awaited");
    }

    #[test]
    fn a_trades_kind_spells_itself_as_the_tests_assume() {
        assert_eq!(PublicTrades.as_str(), TRADES);
    }
}
