//! The task that owns a shared socket.

use super::{
    AttachId, AttachRequest, Attachment, Command, Detach, Frame, Handshake, Protocol,
    RELEASE_TIMEOUT,
    registry::{Discarded, Registry},
};
use crate::subscriber::connect_options;
use fnv::FnvHashSet;
use futures::{SinkExt, StreamExt};
use rustrade_integration::{
    error::SocketError,
    protocol::{
        network::NetworkOptions,
        websocket::{WebSocket, WsError, WsMessage},
    },
};
use std::{future, time::Duration};
use tokio::{sync::mpsc, time::Instant};
use tracing::{debug, warn};
use url::Url;

/// The socket, what authentication reported about it, and what is subscribed on it.
struct Socket<P: Protocol> {
    websocket: WebSocket,
    session: P::Session,
    /// The slots subscribed on this socket and confirmed.
    subscribed: FnvHashSet<P::Slot>,
    /// When to ping next, for a provider that is pinged.
    keepalive: Option<Keepalive>,
}

/// Where a pinged socket is in its keepalive.
struct Keepalive {
    interval: Duration,
    next: Instant,
    /// Whether a ping went out with nothing read since.
    unanswered: bool,
}

impl Keepalive {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            next: Instant::now() + interval,
            unanswered: false,
        }
    }
}

/// How long one operation on the socket may take, counted from its start: every frame it writes
/// and the answer it waits for share one deadline.
#[derive(Clone, Copy)]
struct Limit {
    deadline: Instant,
    length: Duration,
}

impl Limit {
    fn starting_now(length: Duration) -> Self {
        Self {
            deadline: Instant::now() + length,
            length,
        }
    }
}

pub(super) struct Actor<P: Protocol> {
    credentials: P::Credentials,
    network: NetworkOptions,
    commands: mpsc::UnboundedReceiver<Command<P>>,
    /// Handed to each attachment for its detach. Weak, so the task stops once every subscriber
    /// clone and every attachment is gone.
    detach: mpsc::WeakUnboundedSender<Command<P>>,
    socket: Option<Socket<P>>,
    /// The endpoint every registration was attached through: that of the last socket opened.
    endpoint: Option<Url>,
    registry: Registry<P>,
}

enum Event<P: Protocol> {
    Command(Option<Command<P>>),
    Frame(Option<Result<WsMessage, WsError>>),
    Expiry,
    Keepalive,
}

/// What reading one frame amounted to.
enum Read<Answer> {
    /// Routed, and what the frame answered, if anything.
    Done(Vec<Result<Answer, SocketError>>),
    /// The socket is gone, for the reason given.
    Lost(String),
}

/// Why a handshake did not settle.
enum Refusal {
    /// The provider answered with a refusal.
    Refused(SocketError),
    /// No answer: a timeout, a failed send or a lost socket. What the provider holds is unknown.
    Failed(SocketError),
}

impl<P: Protocol> Actor<P> {
    pub(super) fn new(
        credentials: P::Credentials,
        network: NetworkOptions,
        commands: mpsc::UnboundedReceiver<Command<P>>,
        detach: mpsc::WeakUnboundedSender<Command<P>>,
    ) -> Self {
        Self {
            credentials,
            network,
            commands,
            detach,
            socket: None,
            endpoint: None,
            registry: Registry::default(),
        }
    }

    pub(super) async fn run(mut self) {
        loop {
            let expiry = self.registry.next_expiry();
            let ping = self
                .socket
                .as_ref()
                .and_then(|socket| socket.keepalive.as_ref())
                .map(|keepalive| keepalive.next);

            let event = tokio::select! {
                command = self.commands.recv() => Event::Command(command),
                frame = next_frame(&mut self.socket) => Event::Frame(frame),
                () = sleep_until(expiry) => Event::Expiry,
                () = sleep_until(ping) => Event::Keepalive,
            };

            match event {
                Event::Command(Some(Command::Attach(request, reply))) => {
                    // A caller that stopped waiting before its turn, such as a stream whose
                    // initialisation timed out, is not attached: attaching it could mean opening a
                    // socket nobody reads, and its stream retries with a request of its own.
                    if reply.is_closed() {
                        debug!(
                            exchange = %request.exchange,
                            "skipped an attach to the {} connection whose caller stopped waiting",
                            P::NAME,
                        );
                        continue;
                    }
                    let attached = self.attach(*request).await;
                    // A caller that stopped waiting during the attach drops the attachment with
                    // the reply, and its detach follows.
                    let _ = reply.send(attached);
                }
                Event::Command(Some(Command::Detach(id))) => self.detach(id).await,
                Event::Command(None) => break,
                Event::Frame(frame) => {
                    if let Read::Done(answers) = self.read(frame) {
                        for answer in answers {
                            report_unawaited::<P>(answer);
                        }
                    }
                }
                Event::Expiry => self.expire().await,
                Event::Keepalive => self.keepalive().await,
            }
        }

        self.close().await;
    }

    async fn attach(&mut self, request: AttachRequest<P>) -> Result<Attachment<P>, SocketError> {
        // Checked whether or not the socket is open: a reconnect re-subscribes every registration
        // on the endpoint the request names, so they must all have been attached through it.
        if let Some(endpoint) = &self.endpoint
            && *endpoint != request.url
            && !self.registry.is_empty()
        {
            return Err(SocketError::Subscribe(format!(
                "{} is served from {}, but this {} connection is open to {} - streams sharing a \
                 connection must share an endpoint",
                request.exchange,
                request.url,
                P::NAME,
                endpoint,
            )));
        }

        let fresh = match &self.socket {
            Some(_) => {
                let (tx, rx) = mpsc::unbounded_channel();
                if let Some(id) = self.registry.reattach(&request, &tx) {
                    debug!(
                        exchange = %request.exchange,
                        "re-attached to the {} connection's reconnect",
                        P::NAME,
                    );
                    return Ok(self.attachment(id, rx));
                }

                false
            }
            None => {
                self.registry.forget_lost(&request);
                self.connect(&request.url, request.connect_timeout).await?;
                self.registry.hold_lost();

                true
            }
        };

        let attached = self.subscribe(request, fresh).await;

        // A reconnect that did not complete leaves nothing trustworthy on the socket, so every
        // stream goes back to waiting for the next one.
        if attached.is_err() && fresh {
            self.disconnect().await;
        }

        attached
    }

    /// Check `request`, register it, and subscribe whatever the socket does not hold yet.
    ///
    /// On a `fresh` socket that is every registration's slots — the reconnect re-subscribing what
    /// the lost one held — and on an established one only the request's own.
    async fn subscribe(
        &mut self,
        request: AttachRequest<P>,
        fresh: bool,
    ) -> Result<Attachment<P>, SocketError> {
        let Some(socket) = &self.socket else {
            return Err(not_open::<P>());
        };

        P::check(&request, &socket.session, &self.registry)?;

        let exchange = request.exchange;
        let limit = Limit::starting_now(request.timeout);

        // Request order first, so a batch reaches the wire in the order it was asked for. Scoped so
        // no borrowed slot is held across the handshake's awaits, which would demand `Sync` of it.
        let sending = {
            let mut seen = FnvHashSet::default();
            request
                .slots
                .iter()
                .chain(fresh.then(|| self.registry.slots()).into_iter().flatten())
                .filter(|slot| !socket.subscribed.contains(*slot) && seen.insert(*slot))
                .cloned()
                .collect::<Vec<_>>()
        };

        let (tx, rx) = mpsc::unbounded_channel();
        let id = self.registry.insert_live(request, tx);

        let (messages, mut handshake) = P::subscribe(&mut self.registry, id, &sending);

        let mut subscribed = Ok(());
        for message in messages {
            debug!(%exchange, payload = ?message, "sending {} subscription", P::NAME);
            subscribed = self.send(message, limit).await;
            if subscribed.is_err() {
                break;
            }
        }
        if subscribed.is_ok() {
            subscribed = self.handshake(&mut handshake, limit).await;
        }

        match subscribed {
            Ok(()) => {
                // Only for what was sent: an attach whose slots the socket already holds sends
                // nothing.
                if !sending.is_empty() {
                    debug!(
                        %exchange,
                        count = sending.len(),
                        "{} subscriptions confirmed",
                        P::NAME,
                    );
                }
                if let Some(socket) = self.socket.as_mut() {
                    socket.subscribed.extend(sending);
                }

                Ok(self.attachment(id, rx))
            }
            Err(Refusal::Refused(error)) => {
                let orphaned = self.registry.remove(id);
                if !fresh {
                    // A refusal that added nothing leaves nothing to unsubscribe, but the release
                    // still closes the socket should no stream remain.
                    let orphaned = if P::REFUSAL_IS_ATOMIC {
                        Vec::new()
                    } else {
                        orphaned
                    };
                    self.release(orphaned).await;
                }

                Err(P::refused(error))
            }
            Err(Refusal::Failed(error)) => {
                let orphaned = self.registry.remove(id);
                if !fresh {
                    // What this attach sent may be held by the provider even though the
                    // handshake failed; unsubscribing reclaims it.
                    self.release(orphaned).await;
                }

                Err(error)
            }
        }
    }

    /// Read until `handshake` settles or `limit` runs out, routing everything else as usual.
    async fn handshake(
        &mut self,
        handshake: &mut P::Handshake,
        limit: Limit,
    ) -> Result<(), Refusal> {
        if handshake.is_settled() {
            return Ok(());
        }

        loop {
            let Ok(frame) =
                tokio::time::timeout_at(limit.deadline, next_frame(&mut self.socket)).await
            else {
                return Err(Refusal::Failed(unsettled(
                    handshake,
                    handshake.timed_out(limit.length),
                )));
            };

            match self.read(frame) {
                Read::Done(answers) => {
                    // Every confirmation in the frame is observed before any refusal in it is
                    // acted on, wherever in the frame the provider put it: the refusal can then
                    // say what was left unconfirmed, and a refusal sharing a frame with the answer
                    // that would settle the handshake is not lost to it.
                    let mut refusal = None;
                    for answer in answers {
                        match answer {
                            Ok(answer) => handshake.observe(answer),
                            Err(error) => {
                                if let Some(earlier) = refusal.replace(error) {
                                    report_unawaited::<P>(Err(earlier));
                                }
                            }
                        }
                    }

                    if let Some(error) = refusal {
                        return Err(Refusal::Refused(handshake.refusal(error)));
                    }
                    if handshake.is_settled() {
                        return Ok(());
                    }
                }
                Read::Lost(cause) => {
                    return Err(Refusal::Failed(unsettled(
                        handshake,
                        format!("{} connection lost while subscribing: {cause}", P::NAME),
                    )));
                }
            }
        }
    }

    async fn detach(&mut self, id: AttachId) {
        if let Some(orphaned) = self.registry.remove_live(id) {
            self.release(orphaned).await;
        }
    }

    async fn expire(&mut self) {
        let expired = self.registry.expire(Instant::now());

        for discarded in expired.discarded {
            warn!(
                exchange = %discarded.exchange,
                kind = discarded.kind,
                subscriptions = discarded.subscriptions,
                discarded_frames = discarded.frames,
                grace = ?super::REATTACH_GRACE,
                "a {} stream did not re-attach after a reconnect; the frames held for it are \
                 discarded, and a later re-attach is a new attach{}",
                P::NAME,
                P::DISCARDED_ON_EXPIRY,
            );
        }

        for forgotten in expired.forgotten {
            // Usual for a stream dropped while its socket was down; nothing was held for it.
            debug!(
                exchange = %forgotten.exchange,
                kind = forgotten.kind,
                subscriptions = forgotten.subscriptions,
                grace = ?super::REATTACH_GRACE,
                "a {} stream did not re-attach after its connection was lost; it is forgotten, \
                 and a later re-attach is a new attach",
                P::NAME,
            );
        }

        self.release(expired.orphaned).await;
    }

    /// Unsubscribe `slots`, which nothing holds any longer, or close the socket if nothing at all
    /// remains attached.
    ///
    /// Where the provider confirms an unsubscribe, waits for it, so the next handshake cannot read
    /// it as its own answer.
    async fn release(&mut self, slots: Vec<P::Slot>) {
        if self.registry.is_empty() {
            self.close().await;
            return;
        }

        let Some(socket) = self.socket.as_mut() else {
            return;
        };
        if slots.is_empty() {
            return;
        }

        // Not only what was confirmed: an attach whose handshake failed releases what it sent,
        // which the provider may hold unconfirmed.
        for slot in &slots {
            socket.subscribed.remove(slot);
        }

        let limit = Limit::starting_now(RELEASE_TIMEOUT);
        let (messages, handshake) = P::release(&slots);
        for message in messages {
            debug!(payload = ?message, "releasing {} subscriptions", P::NAME);
            if self.send(message, limit).await.is_err() {
                return;
            }
        }

        let Some(mut handshake) = handshake else {
            return;
        };

        match self.handshake(&mut handshake, limit).await {
            Ok(()) => debug!(count = slots.len(), "{} subscriptions released", P::NAME),
            Err(Refusal::Refused(error) | Refusal::Failed(error)) => warn!(
                error = %error.message_with_causes(),
                "{} did not confirm releasing subscriptions no stream holds any longer; they may \
                 still count against the connection's subscription cap",
                P::NAME,
            ),
        }
    }

    /// Open the socket to `url` with the subscriber's network options, bounded by their connect
    /// timeout or, if they set none, by `connect_timeout`.
    async fn connect(&mut self, url: &Url, connect_timeout: Duration) -> Result<(), SocketError> {
        let network = connect_options(&self.network, connect_timeout);
        let (websocket, session) = P::connect(&self.credentials, url, &network).await?;

        self.endpoint = Some(url.clone());
        self.socket = Some(Socket {
            websocket,
            session,
            subscribed: FnvHashSet::default(),
            keepalive: P::KEEPALIVE.map(Keepalive::new),
        });

        Ok(())
    }

    /// Send one frame, giving up when `limit` runs out. A failed send loses the socket, and so
    /// does one that does not complete in time.
    ///
    /// The limit is what keeps a socket whose writes no longer drain (a peer that stopped reading,
    /// a route that drops everything) from holding this task, and with it every stream sharing the
    /// socket, inside the send.
    async fn send(&mut self, message: WsMessage, limit: Limit) -> Result<(), Refusal> {
        let Some(socket) = self.socket.as_mut() else {
            return Err(Refusal::Failed(not_open::<P>()));
        };

        match tokio::time::timeout_at(limit.deadline, socket.websocket.send(message)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                let cause = error.to_string();
                self.lose(&cause);
                Err(Refusal::Failed(SocketError::WebSocket(Box::new(error))))
            }
            Err(_elapsed) => {
                let cause = format!("a frame could not be sent within {:?}", limit.length);
                self.lose(&cause);
                Err(Refusal::Failed(SocketError::Subscribe(format!(
                    "{} connection lost: {cause}",
                    P::NAME
                ))))
            }
        }
    }

    /// Ping the provider, or lose the socket if it delivered nothing since the last ping.
    async fn keepalive(&mut self) {
        let Some(keepalive) = self
            .socket
            .as_mut()
            .and_then(|socket| socket.keepalive.as_mut())
        else {
            return;
        };

        if keepalive.unanswered {
            let cause = format!(
                "nothing received from {} within {:?} of a ping",
                P::NAME,
                keepalive.interval
            );
            self.lose(&cause);
            return;
        }

        // Bounded by the interval, so a ping that cannot be written loses the socket by the time
        // the next ping is due, as one that goes unanswered does.
        let limit = Limit::starting_now(keepalive.interval);
        keepalive.unanswered = true;
        keepalive.next = limit.deadline;

        // A failed send loses the socket, which is all there is to do about it.
        let _ = self.send(P::ping(), limit).await;
    }

    /// Classify one read, routing whatever it carries for the streams.
    fn read(&mut self, frame: Option<Result<WsMessage, WsError>>) -> Read<P::Answer> {
        let message = match frame {
            Some(Ok(message)) => message,
            Some(Err(error)) => return self.lose(&error.to_string()),
            None => return self.lose("the socket ended"),
        };

        // Anything read, not only the pong, shows the socket alive: a pong can queue behind a
        // burst of frames.
        if let Some(keepalive) = self
            .socket
            .as_mut()
            .and_then(|socket| socket.keepalive.as_mut())
        {
            keepalive.unanswered = false;
        }

        match P::read(&mut self.registry, &message) {
            Frame::Answers(answers) => Read::Done(answers),
            Frame::Closed(cause) => self.lose(&cause),
        }
    }

    /// The socket is gone: every stream on it ends, and waits for one of them to reconnect.
    fn lose(&mut self, cause: &str) -> Read<P::Answer> {
        if self.socket.take().is_some() {
            warn!(
                cause,
                endpoint = self.endpoint.as_ref().map(tracing::field::display),
                streams = self.registry.len(),
                "{} connection lost; every stream sharing it ends, and the first to re-attach \
                 reconnects for all of them",
                P::NAME,
            );
        }
        self.lose_all();

        Read::Lost(cause.to_owned())
    }

    /// Close the socket deliberately, and leave every registration waiting for a reconnect.
    async fn disconnect(&mut self) {
        self.close().await;
        self.lose_all();
    }

    fn lose_all(&mut self) {
        for Discarded {
            exchange,
            kind,
            subscriptions,
            frames,
        } in self.registry.lose_all(Instant::now())
        {
            warn!(
                %exchange,
                kind,
                subscriptions,
                discarded_frames = frames,
                "a {} reconnect was lost before this stream re-attached to it; the frames held \
                 for it are discarded{}",
                P::NAME,
                P::DISCARDED_ON_LOSS,
            );
        }
    }

    async fn close(&mut self) {
        if let Some(mut socket) = self.socket.take() {
            debug!(
                endpoint = self.endpoint.as_ref().map(tracing::field::display),
                "closing {} connection",
                P::NAME
            );
            // Best effort: the connection is being discarded either way. Bounded, as a send is, so
            // a socket whose writes no longer drain cannot hold the task in its close.
            let _ = tokio::time::timeout(RELEASE_TIMEOUT, socket.websocket.close(None)).await;
        }
    }

    fn attachment(
        &self,
        id: AttachId,
        frames: mpsc::UnboundedReceiver<WsMessage>,
    ) -> Attachment<P> {
        Attachment {
            frames,
            _detach: Detach {
                id,
                commands: self.detach.upgrade(),
            },
        }
    }
}

/// The error a handshake that did not settle, for `reason`, fails with: naming what it had not
/// confirmed, when it can.
fn unsettled<Answer>(handshake: &impl Handshake<Answer>, reason: String) -> SocketError {
    match handshake.unconfirmed() {
        Some(unacknowledged) => SocketError::Unacknowledged {
            reason,
            unacknowledged,
        },
        None => SocketError::Subscribe(reason),
    }
}

fn not_open<P: Protocol>() -> SocketError {
    SocketError::Subscribe(format!("{} connection is not open", P::NAME))
}

/// Log an answer no handshake was waiting for.
fn report_unawaited<P: Protocol>(answer: Result<P::Answer, SocketError>) {
    match answer {
        Ok(answer) => debug!(?answer, "{} answer outside a handshake", P::NAME),
        Err(error) => warn!(
            error = %error.message_with_causes(),
            "{} reported an error outside a subscribe; the error need not name a subscription, so \
             check whether a stream on this connection has gone quiet",
            P::NAME,
        ),
    }
}

async fn next_frame<P: Protocol>(
    socket: &mut Option<Socket<P>>,
) -> Option<Result<WsMessage, WsError>> {
    match socket {
        Some(socket) => socket.websocket.next().await,
        None => future::pending().await,
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => future::pending().await,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::subscriber::shared::{Connections, Frame};
    use futures::FutureExt;
    use rustrade_instrument::exchange::ExchangeId;
    use rustrade_integration::{protocol::websocket::connect_with, subscription::SubscriptionId};
    use tokio::net::TcpListener;
    use tokio_tungstenite::WebSocketStream;

    const KEEPALIVE: Duration = Duration::from_millis(100);

    /// Serve one WebSocket on a local port, handing the accepted socket to `serve`.
    async fn server<F, Fut>(serve: F) -> Url
    where
        F: FnOnce(WebSocketStream<tokio::net::TcpStream>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("ws://{}", listener.local_addr().unwrap())).unwrap();

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            serve(websocket).await;
        });

        url
    }

    fn request<P: Protocol<Slot = &'static str, Batch = ()>>(url: Url) -> AttachRequest<P> {
        AttachRequest {
            exchange: ExchangeId::Other,
            url,
            kind: "public_trades",
            slots: vec!["AAPL", "MSFT"],
            timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            batch: (),
        }
    }

    /// A pinged provider whose subscribes need no answer. With `TEXT` it pings with its own text
    /// message, [`TEXT_PING`], rather than a WebSocket ping frame. With `BULKY_PING` or
    /// `BULKY_SUBSCRIBE` that frame is, or each subscribe sends, a frame of [`BULKY`] bytes; a
    /// bulky subscribe's handshake never settles.
    #[derive(Debug)]
    struct Pinged<
        const TEXT: bool = false,
        const BULKY_PING: bool = false,
        const BULKY_SUBSCRIBE: bool = false,
    >;

    /// A provider that counts only its own messages as a client being alive.
    type TextPinged = Pinged<true>;

    /// A provider whose ping cannot be written to a peer that does not read.
    type BulkyPing = Pinged<false, true>;

    /// A provider whose subscribe cannot be written to a peer that does not read.
    type BulkySubscribe = Pinged<false, false, true>;

    const TEXT_PING: &str = "ping";

    /// More than the loopback socket buffers on both ends hold, so writing it to a peer that does
    /// not read never completes.
    const BULKY: usize = 64 << 20;

    /// What [`Pinged`] sends to release `slots`.
    fn release_text(slots: &[&'static str]) -> String {
        format!("release {}", slots.join(","))
    }

    fn bulky() -> WsMessage {
        WsMessage::binary(vec![0_u8; BULKY])
    }

    /// Settled from the start, or, with `false`, never: no answer settles it.
    struct Settled(bool);

    impl Handshake<()> for Settled {
        fn is_settled(&self) -> bool {
            self.0
        }

        fn observe(&mut self, (): ()) {}

        fn timed_out(&self, _: Duration) -> String {
            "timed out".to_owned()
        }
    }

    impl<const TEXT: bool, const BULKY_PING: bool, const BULKY_SUBSCRIBE: bool> Protocol
        for Pinged<TEXT, BULKY_PING, BULKY_SUBSCRIBE>
    {
        const NAME: &'static str = "Pinged";
        const CONNECTION_PER_ENDPOINT: bool = false;
        const REFUSAL_IS_ATOMIC: bool = false;
        const KEEPALIVE: Option<Duration> = Some(KEEPALIVE);

        type Credentials = ();
        type Slot = &'static str;
        type Batch = ();
        type Session = ();
        type Answer = ();
        type Handshake = Settled;

        async fn connect(
            _: &(),
            url: &Url,
            network: &NetworkOptions,
        ) -> Result<(WebSocket, ()), SocketError> {
            Ok((connect_with(url.clone(), network).await?, ()))
        }

        fn subscribe(
            _: &mut Registry<Self>,
            _: AttachId,
            _: &[&'static str],
        ) -> (Vec<WsMessage>, Settled) {
            let messages = if BULKY_SUBSCRIBE {
                vec![bulky()]
            } else {
                Vec::new()
            };
            (messages, Settled(!BULKY_SUBSCRIBE))
        }

        fn release(slots: &[&'static str]) -> (Vec<WsMessage>, Option<Settled>) {
            // No confirmation to wait for.
            (vec![WsMessage::text(release_text(slots))], None)
        }

        fn read(_: &mut Registry<Self>, _: &WsMessage) -> Frame<()> {
            Frame::Answers(Vec::new())
        }

        fn ping() -> WsMessage {
            if BULKY_PING {
                bulky()
            } else if TEXT {
                WsMessage::text(TEXT_PING)
            } else {
                WsMessage::Ping(Default::default())
            }
        }
    }

    /// A log written by a test's own subscriber.
    #[derive(Clone, Default)]
    struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// An error no handshake was waiting for is logged with its cause, which the error's own
    /// message leaves out.
    #[test]
    fn an_unawaited_error_is_logged_with_its_cause() {
        let error = serde_json::from_str::<u8>("nonsense").unwrap_err();
        let cause = error.to_string();
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            report_unawaited::<Pinged>(Err(SocketError::Deserialise {
                error,
                payload: "nonsense".to_owned(),
            }));
        });

        let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(
            logged.contains("Pinged reported an error outside a subscribe"),
            "{logged}"
        );
        assert!(logged.contains(&cause), "{logged}");
    }

    /// A local endpoint that accepts TCP connections and never completes an upgrade, counting the
    /// connections it accepted.
    async fn stalling_endpoint() -> (Url, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("ws://{}", listener.local_addr().unwrap())).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                held.push(stream);
            }
        });
        (url, accepted)
    }

    /// The subscriber's connect timeout replaces the connector's.
    #[tokio::test]
    async fn the_network_options_connect_timeout_replaces_the_requests() {
        const CONNECT: Duration = Duration::from_millis(200);
        let (url, _accepted) = stalling_endpoint().await;
        let connections =
            Connections::<Pinged>::new((), NetworkOptions::default().with_connect_timeout(CONNECT));

        let result = connections.attach(request::<Pinged>(url)).await;

        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout }) if timeout == CONNECT),
            "{result:?}"
        );
    }

    /// The subscriber's local address reaches the connection.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_connection_comes_from_the_network_options_local_address() {
        use crate::exchange::http::network_test::{LOOPBACK_2, from_loopback_2};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("ws://{}", listener.local_addr().unwrap())).unwrap();
        let peer = tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // Keep the socket open until the client goes.
            tokio::spawn(async move { while let Some(Ok(_)) = websocket.next().await {} });
            peer.ip()
        });
        let connections = Connections::<Pinged>::new((), from_loopback_2());

        let _attachment = connections.attach(request::<Pinged>(url)).await.unwrap();

        assert_eq!(peer.await.unwrap(), LOOPBACK_2);
    }

    #[tokio::test]
    async fn a_stalled_connect_times_out_and_an_attach_abandoned_meanwhile_is_skipped() {
        use std::sync::atomic::Ordering;
        const CONNECT: Duration = Duration::from_millis(300);
        let (url, accepted) = stalling_endpoint().await;
        let connections = Connections::<Pinged>::new((), NetworkOptions::default());
        let stalled = AttachRequest {
            connect_timeout: CONNECT,
            ..request::<Pinged>(url.clone())
        };
        let abandoned = AttachRequest {
            connect_timeout: CONNECT,
            ..request::<Pinged>(url)
        };

        // The first attach holds the connection task in its connect; the second is queued behind
        // it, and its caller gives up before the task reaches it.
        let (stalled, abandoned) = futures::join!(connections.attach(stalled), async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tokio::time::timeout(Duration::from_millis(50), connections.attach(abandoned)).await
        });

        assert!(
            matches!(stalled, Err(SocketError::ConnectTimeout { timeout }) if timeout == CONNECT),
            "{stalled:?}"
        );
        assert!(abandoned.is_err(), "the abandoned attach completed");
        // Had the task attached the abandoned request, it would have dialled a second time.
        tokio::time::sleep(CONNECT * 2).await;
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_socket_that_answers_its_pings_is_kept() {
        // Reading is what answers a ping: tungstenite queues the pong as the ping is read.
        let url =
            server(
                |mut websocket| async move { while let Some(Ok(_)) = websocket.next().await {} },
            )
            .await;

        let connections = Connections::<Pinged>::new((), NetworkOptions::default());
        let mut attachment = connections.attach(request(url)).await.unwrap();

        let ended = tokio::time::timeout(KEEPALIVE * 6, attachment.next()).await;
        assert!(ended.is_err(), "the attachment ended: {ended:?}");
    }

    #[tokio::test]
    async fn the_keepalive_sends_the_protocols_own_ping() {
        let (seen, ping_seen) = tokio::sync::oneshot::channel();
        let url = server(|mut websocket| async move {
            let mut seen = Some(seen);
            while let Some(Ok(message)) = websocket.next().await {
                if message == WsMessage::text(TEXT_PING) {
                    if let Some(seen) = seen.take() {
                        let _ = seen.send(());
                    }
                    // Answered as such a provider answers it: with a message of its own.
                    let _ = websocket.send(WsMessage::text("pong")).await;
                }
            }
        })
        .await;

        let connections = Connections::<TextPinged>::new((), NetworkOptions::default());
        let mut attachment = connections.attach(request(url)).await.unwrap();

        tokio::time::timeout(KEEPALIVE * 4, ping_seen)
            .await
            .expect("the provider's own ping was not sent within the keepalive")
            .unwrap();
        let ended = tokio::time::timeout(KEEPALIVE * 6, attachment.next()).await;
        assert!(ended.is_err(), "the attachment ended: {ended:?}");
    }

    #[tokio::test]
    async fn a_socket_silent_after_a_ping_is_lost() {
        // Never reads, so never answers a ping, and holds the socket open meanwhile.
        let url = server(|websocket| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(websocket);
        })
        .await;

        let connections = Connections::<Pinged>::new((), NetworkOptions::default());
        let mut attachment = connections.attach(request(url)).await.unwrap();

        // Lost at the second ping at the latest, after two intervals.
        let ended = tokio::time::timeout(KEEPALIVE * 4, attachment.next())
            .await
            .expect("a socket that never answered a ping was not lost");
        assert!(
            ended.is_none(),
            "expected the attachment to end, got {ended:?}"
        );
    }

    /// Hold the accepted socket open for the test's length without reading from it, so nothing
    /// written to it drains once the socket buffers fill.
    async fn unread() -> Url {
        server(|websocket| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(websocket);
        })
        .await
    }

    #[tokio::test]
    async fn a_ping_that_cannot_be_written_loses_the_socket() {
        let connections = Connections::<BulkyPing>::new((), NetworkOptions::default());
        let mut attachment = connections.attach(request(unread().await)).await.unwrap();

        // The first ping goes out after one interval and is given one more to be written.
        // Lost after about two intervals; the wait is wider so a loaded runner, which must also
        // build the bulky frame, does not fail it.
        let ended = tokio::time::timeout(KEEPALIVE * 20, attachment.next())
            .await
            .expect("a socket whose ping could not be written was not lost");
        assert!(
            ended.is_none(),
            "expected the attachment to end, got {ended:?}"
        );
    }

    /// Serve one socket, forwarding every text frame it reads to the returned receiver and
    /// reporting a close frame as `"close"`.
    async fn recording() -> (Url, mpsc::UnboundedReceiver<String>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let url = server(move |mut websocket| async move {
            while let Some(Ok(message)) = websocket.next().await {
                let seen = match message {
                    WsMessage::Text(text) => text.to_string(),
                    WsMessage::Close(_) => "close".to_owned(),
                    _ => continue,
                };
                let _ = tx.send(seen);
            }
        })
        .await;
        (url, rx)
    }

    #[tokio::test]
    async fn a_detach_releases_what_only_it_held_and_the_last_closes_the_socket() {
        let (url, mut seen) = recording().await;
        let connections = Connections::<Pinged>::new((), NetworkOptions::default());
        let first = connections.attach(request(url.clone())).await.unwrap();
        let second = connections
            .attach(AttachRequest {
                slots: vec!["MSFT", "TSLA"],
                ..request::<Pinged>(url)
            })
            .await
            .unwrap();

        drop(second);
        let released = tokio::time::timeout(Duration::from_secs(5), seen.recv()).await;
        assert_eq!(released, Ok(Some(release_text(&["TSLA"]))));

        drop(first);
        let closed = tokio::time::timeout(Duration::from_secs(5), seen.recv()).await;
        assert_eq!(closed, Ok(Some("close".to_owned())));
    }

    #[tokio::test]
    async fn a_subscribe_that_cannot_be_written_fails_within_its_timeout() {
        const TIMEOUT: Duration = Duration::from_millis(300);
        let connections = Connections::<BulkySubscribe>::new((), NetworkOptions::default());
        let request = AttachRequest {
            timeout: TIMEOUT,
            ..request::<BulkySubscribe>(unread().await)
        };

        let error = tokio::time::timeout(TIMEOUT * 10, connections.attach(request))
            .await
            .expect("an attach whose subscribe could not be written did not return")
            .expect_err("an attach whose subscribe could not be written attached");

        assert!(
            matches!(&error, SocketError::Subscribe(reason) if reason.contains(
                "Pinged connection lost: a frame could not be sent within 300ms"
            )),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_subscribes_writes_and_its_handshake_share_one_deadline() {
        use tokio::io::AsyncReadExt;
        // Long enough that the 64 MiB write still fits in the second half on a loaded runner (a
        // debug build, one thread shared with the server); otherwise the write times out first
        // and the attach fails on the wrong error.
        const TIMEOUT: Duration = Duration::from_secs(4);
        // Reads nothing for half the timeout, so the subscribe's write completes only then, and
        // afterwards drains the socket's bytes unparsed: the frame exceeds what a WebSocket read
        // accepts by default.
        let url = server(|mut websocket| async move {
            tokio::time::sleep(TIMEOUT / 2).await;
            let mut buffer = vec![0_u8; 1 << 16];
            while websocket
                .get_mut()
                .read(&mut buffer)
                .await
                .is_ok_and(|read| read > 0)
            {}
        })
        .await;
        let connections = Connections::<BulkySubscribe>::new((), NetworkOptions::default());
        let request = AttachRequest {
            timeout: TIMEOUT,
            ..request::<BulkySubscribe>(url)
        };

        let started = Instant::now();
        let error = connections
            .attach(request)
            .await
            .expect_err("a subscribe whose handshake never settles attached");
        let elapsed = started.elapsed();

        // The handshake, not the write, ran out, and only with what the write left of the
        // deadline: a deadline of its own would end it no sooner than one and a half timeouts.
        assert!(
            matches!(&error, SocketError::Subscribe(reason) if reason == "timed out"),
            "{error:?}"
        );
        assert!(elapsed < TIMEOUT * 5 / 4, "the attach took {elapsed:?}");
    }

    /// A provider answering a subscribe with a frame of one character per slot: `y` a
    /// confirmation, anything else a refusal naming nothing.
    #[derive(Debug)]
    struct Answered;

    struct Counted {
        sending: Vec<&'static str>,
        expected: usize,
        confirmed: usize,
    }

    impl Handshake<()> for Counted {
        fn is_settled(&self) -> bool {
            self.confirmed >= self.expected
        }

        fn observe(&mut self, (): ()) {
            self.confirmed += 1;
        }

        fn timed_out(&self, _: Duration) -> String {
            "timed out".to_owned()
        }

        /// The slots after those confirmed: the provider answers in the order they were sent.
        fn unconfirmed(&self) -> Option<Vec<SubscriptionId>> {
            Some(
                self.sending[self.confirmed..]
                    .iter()
                    .map(|slot| SubscriptionId::from(*slot))
                    .collect(),
            )
        }

        fn refusal(&self, error: SocketError) -> SocketError {
            SocketError::Subscribe(format!(
                "{error}; {} of {} confirmed",
                self.confirmed, self.expected
            ))
        }
    }

    impl Protocol for Answered {
        const NAME: &'static str = "Answered";
        const CONNECTION_PER_ENDPOINT: bool = false;
        const REFUSAL_IS_ATOMIC: bool = false;

        type Credentials = ();
        type Slot = &'static str;
        type Batch = ();
        type Session = ();
        type Answer = ();
        type Handshake = Counted;

        async fn connect(
            _: &(),
            url: &Url,
            network: &NetworkOptions,
        ) -> Result<(WebSocket, ()), SocketError> {
            Ok((connect_with(url.clone(), network).await?, ()))
        }

        fn subscribe(
            _: &mut Registry<Self>,
            _: AttachId,
            sending: &[&'static str],
        ) -> (Vec<WsMessage>, Counted) {
            (
                vec![WsMessage::text(sending.join(","))],
                Counted {
                    sending: sending.to_vec(),
                    expected: sending.len(),
                    confirmed: 0,
                },
            )
        }

        fn release(_: &[&'static str]) -> (Vec<WsMessage>, Option<Counted>) {
            (Vec::new(), None)
        }

        fn read(_: &mut Registry<Self>, message: &WsMessage) -> Frame<()> {
            let WsMessage::Text(text) = message else {
                return Frame::Answers(Vec::new());
            };

            Frame::Answers(
                text.chars()
                    .map(|answer| match answer {
                        'y' => Ok(()),
                        _ => Err(SocketError::Subscribe("refused".to_owned())),
                    })
                    .collect(),
            )
        }
    }

    /// Answer the one subscribe with `answers`, then hold the socket open.
    async fn answering(answers: &'static str) -> Url {
        server(move |mut websocket| async move {
            websocket.next().await.unwrap().unwrap();
            websocket.send(WsMessage::text(answers)).await.unwrap();
            while let Some(Ok(_)) = websocket.next().await {}
        })
        .await
    }

    #[tokio::test]
    async fn a_refusal_ahead_of_the_confirmations_in_its_frame_counts_them() {
        let connections = Connections::<Answered>::new((), NetworkOptions::default());

        let error = connections
            .attach(request(answering("ny").await))
            .await
            .expect_err("a refused subscribe attached");

        assert!(
            error.to_string().contains("refused; 1 of 2 confirmed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_refusal_sharing_a_frame_with_the_settling_answer_is_not_lost() {
        let connections = Connections::<Answered>::new((), NetworkOptions::default());

        let error = connections
            .attach(request(answering("yyn").await))
            .await
            .expect_err("a refused subscribe attached");

        assert!(
            error.to_string().contains("refused; 2 of 2 confirmed"),
            "{error}"
        );
    }

    /// Answer the one subscribe with `answers`, then close the socket.
    async fn answering_then_closing(answers: &'static str) -> Url {
        server(move |mut websocket| async move {
            websocket.next().await.unwrap().unwrap();
            websocket.send(WsMessage::text(answers)).await.unwrap();
            websocket.close(None).await.unwrap();
        })
        .await
    }

    fn unacknowledged(error: SocketError) -> (String, Vec<SubscriptionId>) {
        match error {
            SocketError::Unacknowledged {
                reason,
                unacknowledged,
            } => (reason, unacknowledged),
            other => panic!("expected Unacknowledged, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_timeout_names_what_the_handshake_did_not_confirm() {
        let connections = Connections::<Answered>::new((), NetworkOptions::default());
        let mut request = request(answering("y").await);
        request.timeout = Duration::from_millis(200);

        let error = connections
            .attach(request)
            .await
            .expect_err("an unconfirmed subscribe attached");

        let (reason, unacknowledged) = unacknowledged(error);
        assert_eq!(reason, "timed out");
        assert_eq!(unacknowledged, [SubscriptionId::from("MSFT")]);
    }

    #[tokio::test]
    async fn a_lost_connection_names_what_the_handshake_did_not_confirm() {
        let connections = Connections::<Answered>::new((), NetworkOptions::default());

        let error = connections
            .attach(request(answering_then_closing("y").await))
            .await
            .expect_err("an unconfirmed subscribe attached");

        let (reason, unacknowledged) = unacknowledged(error);
        assert!(
            reason.starts_with("Answered connection lost while subscribing"),
            "{reason}"
        );
        assert_eq!(unacknowledged, [SubscriptionId::from("MSFT")]);
    }

    #[tokio::test]
    async fn confirmations_alone_settle_the_handshake() {
        let connections = Connections::<Answered>::new((), NetworkOptions::default());

        let mut attachment = connections
            .attach(request(answering("yy").await))
            .await
            .unwrap();

        assert!(attachment.next().now_or_never().is_none());
    }
}
