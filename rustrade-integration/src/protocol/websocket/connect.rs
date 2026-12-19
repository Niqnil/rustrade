//! Opening a [`WebSocket`] connection: [`connect`], [`connect_with_timeout`] and [`connect_with`].

use super::{WebSocket, WsError};
use crate::error::SocketError;
use hyper_util::client::legacy::connect::{
    HttpConnector,
    dns::{GaiResolver, Name},
};
use rustls::{ClientConfig, crypto::CryptoProvider};
use std::{
    error::Error as StdError,
    fmt::{self, Debug},
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::OnceCell;
use tokio_tungstenite::{
    Connector, client_async_tls_with_config,
    tungstenite::{
        client::IntoClientRequest,
        error::{TlsError, UrlError},
        http::Uri,
    },
};
use tower_service::Service;
use tracing::debug;

/// How long [`connect`] waits for a WebSocket connection to be established.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the first address family is tried alone before the other joins the race.
///
/// RFC 8305 recommends 250 ms; this is hyper-util's default, the delay the REST clients use.
const HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(300);

/// How [`connect_with`] establishes a [`WebSocket`] connection.
///
/// [`ConnectOptions::default`] is what [`connect`] uses: a [`DEFAULT_CONNECT_TIMEOUT`], the
/// operating system's trust store for `wss://`, and no local address.
#[derive(Clone)]
pub struct ConnectOptions {
    timeout: Duration,
    tls: Option<Connector>,
    local_address: Option<IpAddr>,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_CONNECT_TIMEOUT,
            tls: None,
            local_address: None,
        }
    }
}

impl ConnectOptions {
    /// Bound establishing the connection as a whole (resolving the host, the TCP connect, the TLS
    /// handshake and the HTTP upgrade) by `timeout`.
    ///
    /// A peer that accepts the TCP connection but never completes the handshake would otherwise
    /// hold the attempt open indefinitely. On expiry the attempt is dropped, which closes whatever
    /// part of the connection was open. Each TCP connect is also bounded by its share of
    /// `timeout` (split evenly between the addresses of its family), so one unresponsive address
    /// does not use it all.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Use `connector` for the TLS of a `wss://` connection, in place of the operating system's
    /// trust store (see [`connect_with`] § TLS).
    ///
    /// A `ws://` connection ignores it, and a [`Connector::Plain`] makes a `wss://` connect fail
    /// with [`SocketError::WebSocket`].
    #[must_use]
    pub fn with_tls(mut self, connector: Connector) -> Self {
        self.tls = Some(connector);
        self
    }

    /// Connect from `address`, for a venue that accepts an API key only from listed addresses.
    ///
    /// Only destinations of `address`'s family are tried: an IPv4 address connects only to the
    /// host's IPv4 addresses, an IPv6 one only to its IPv6 addresses. The unspecified address
    /// (`0.0.0.0` or `::`) picks the family and leaves the operating system to choose the local
    /// address. When the host has no address of that family, the connect fails with
    /// [`SocketError::WebSocket`] (an I/O error).
    #[must_use]
    pub fn with_local_address(mut self, address: IpAddr) -> Self {
        self.local_address = Some(address);
        self
    }

    /// The bound on establishing the connection (see [`with_timeout`](Self::with_timeout)).
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// The local address connections are made from, if set (see
    /// [`with_local_address`](Self::with_local_address)).
    pub fn local_address(&self) -> Option<IpAddr> {
        self.local_address
    }
}

impl Debug for ConnectOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `Connector` is not `Debug`: say only whether the caller supplied one.
        let tls = if self.tls.is_some() {
            "caller's connector"
        } else {
            "system trust store"
        };
        f.debug_struct("ConnectOptions")
            .field("timeout", &self.timeout)
            .field("tls", &tls)
            .field("local_address", &self.local_address)
            .finish()
    }
}

/// Connect asynchronously to a [`WebSocket`] server with [`ConnectOptions::default`].
///
/// # Errors
/// As [`connect_with`].
pub async fn connect<R>(request: R) -> Result<WebSocket, SocketError>
where
    R: IntoClientRequest + Unpin + Debug,
{
    connect_with(request, &ConnectOptions::default()).await
}

/// Connect asynchronously to a [`WebSocket`] server, giving up after `timeout`, with the other
/// [`ConnectOptions`] at their defaults.
///
/// # Errors
/// As [`connect_with`].
pub async fn connect_with_timeout<R>(
    request: R,
    timeout: Duration,
) -> Result<WebSocket, SocketError>
where
    R: IntoClientRequest + Unpin + Debug,
{
    connect_with(request, &ConnectOptions::default().with_timeout(timeout)).await
}

/// Connect asynchronously to a [`WebSocket`] server as `options` say.
///
/// # Dialling
/// The host is resolved and the TCP connection opened by hyper-util's `HttpConnector`, as the
/// REST clients' connections are: when the host has both IPv6 and IPv4 addresses, the family
/// listed first is tried, and the other joins the race after 300 ms ("happy eyeballs", RFC 8305),
/// so a broken route for one family costs 300 ms rather than the whole connect timeout. Within a
/// family the addresses are tried in turn, each bounded by its share of the connect timeout.
/// The socket has `TCP_NODELAY` set, so a small frame (a subscription, a pong, an authentication
/// message) goes out at once instead of waiting on Nagle's algorithm.
///
/// # TLS
/// A `wss://` connection verifies the server against the operating system's trust store, through
/// the platform verifier, as the REST clients do, so a certificate authority an organisation
/// installs on its hosts (a TLS-inspecting proxy, a private mirror) is trusted by both. The
/// configuration is built on the first `wss://` connect and reused for the process's life; it uses
/// the process-default rustls `CryptoProvider` if the application installed one by then, else
/// aws-lc-rs: an application that wants its own provider installs it before the first `wss://`
/// connect, since one installed later is not used. [`ConnectOptions::with_tls`] replaces the
/// configuration with the caller's own (another root store, a client certificate).
///
/// On Linux the platform verifier reads the system's CA certificates when the configuration is
/// built, so a certificate installed later is trusted only after a restart; on macOS and Windows
/// it asks the operating system's store at each handshake. A host with no readable CA certificate
/// cannot build it: every `wss://` connect then fails with a TLS error, and the next one tries
/// again to build it. The REST clients fail on such a host too.
///
/// # Errors
/// - [`SocketError::ConnectTimeout`] if the connection is not established within the options'
///   timeout, or the TCP connect whose failure is reported (below) ran out of its share of it.
/// - [`SocketError::WebSocket`] if establishing it fails: the request is invalid (a scheme other
///   than `ws` or `wss`), the host does not resolve, no address accepts the TCP connection, the
///   default TLS configuration cannot be built (a TLS error; see § TLS), or the TLS handshake or
///   the HTTP upgrade fails.
///
/// When no address accepts the TCP connection, the failure reported is the first of the family
/// that failed last: with both families tried, an IPv4 refusal can be reported as the IPv6
/// attempt's timeout, or the other way round. It is an I/O error with that failure's
/// [`io::ErrorKind`] and its message; the operating system's error code is not kept.
pub async fn connect_with<R>(request: R, options: &ConnectOptions) -> Result<WebSocket, SocketError>
where
    R: IntoClientRequest + Unpin + Debug,
{
    debug!(
        ?request,
        ?options,
        "attempting to establish WebSocket connection"
    );
    let timeout = options.timeout;
    match tokio::time::timeout(timeout, establish(request, options)).await {
        Ok(result) => result,
        Err(_elapsed) => Err(SocketError::ConnectTimeout { timeout }),
    }
}

/// Everything [`connect_with`] bounds by its timeout.
async fn establish<R>(request: R, options: &ConnectOptions) -> Result<WebSocket, SocketError>
where
    R: IntoClientRequest,
{
    establish_via(request, options, GaiResolver::new()).await
}

/// [`establish`] resolving the host with `resolver`, which tests replace to give a host several
/// addresses.
async fn establish_via<R, D>(
    request: R,
    options: &ConnectOptions,
    resolver: D,
) -> Result<WebSocket, SocketError>
where
    R: IntoClientRequest,
    D: Service<Name> + Clone + Send + Sync + 'static,
    D::Response: Iterator<Item = SocketAddr>,
    D::Error: Into<Box<dyn StdError + Send + Sync>>,
    D::Future: Send,
{
    let request = request.into_client_request().map_err(websocket_error)?;
    let target = dial_target(request.uri()).map_err(websocket_error)?;
    // Before the dial, so a TLS that cannot be built opens no connection.
    let tls = match (&options.tls, request.uri().scheme_str()) {
        (Some(connector), _) => Some(connector.clone()),
        (None, Some("wss")) => Some(default_tls().await?),
        // `ws://`: tokio-tungstenite makes no TLS for a plain connection.
        (None, _) => None,
    };

    let mut dialer = HttpConnector::new_with_resolver(resolver);
    dialer.set_nodelay(true);
    // Also what narrows the destinations to the local address's family: hyper-util filters them
    // only while happy eyeballs is on.
    dialer.set_happy_eyeballs_timeout(Some(HAPPY_EYEBALLS_DELAY));
    dialer.set_connect_timeout(Some(options.timeout));
    dialer.set_local_address(options.local_address);
    let socket = dialer
        .call(target)
        .await
        .map_err(|error| dial_error(&error, options))?
        .into_inner();
    debug!(peer = ?socket.peer_addr().ok(), "WebSocket TCP connection established");

    let (websocket, _response) = client_async_tls_with_config(request, socket, None, tls)
        .await
        .map_err(websocket_error)?;
    Ok(websocket)
}

/// The `http://host:port` the dialler takes for a `ws://` or `wss://` URI, with the port explicit:
/// hyper-util defaults a missing port by the `http`/`https` scheme, which a WebSocket URI does
/// not have.
///
/// A scheme other than `ws` or `wss` is refused here, before anything is dialled.
fn dial_target(uri: &Uri) -> Result<Uri, WsError> {
    let default_port = match uri.scheme_str() {
        Some("wss") => 443,
        Some("ws") => 80,
        _ => return Err(WsError::Url(UrlError::UnsupportedUrlScheme)),
    };
    let host = uri.host().ok_or(WsError::Url(UrlError::NoHostName))?;
    let port = uri.port_u16().unwrap_or(default_port);
    // `host()` keeps an IPv6 literal's brackets, as an authority needs them.
    Uri::builder()
        .scheme("http")
        .authority(format!("{host}:{port}"))
        .path_and_query("/")
        .build()
        .map_err(WsError::HttpFormat)
}

/// A failed dial as a [`SocketError`]: a TCP connect that ran out of its share of the timeout is a
/// [`SocketError::ConnectTimeout`], anything else an I/O error keeping the cause's kind.
fn dial_error(error: &(dyn StdError + 'static), options: &ConnectOptions) -> SocketError {
    let cause = error.source();
    let io_cause = cause.and_then(|cause| cause.downcast_ref::<io::Error>());
    // hyper-util's own per-address bound: a `TimedOut` wrapping tokio's `Elapsed`. The operating
    // system's own `TimedOut` (it gave up on the SYN) stays an I/O error: the options' timeout has
    // not necessarily run out.
    if io_cause
        .and_then(io::Error::get_ref)
        .is_some_and(|inner| inner.is::<tokio::time::error::Elapsed>())
    {
        return SocketError::ConnectTimeout {
            timeout: options.timeout,
        };
    }
    let kind = io_cause.map_or(io::ErrorKind::Other, io::Error::kind);
    let mut message = match cause {
        Some(cause) => format!("{error}: {cause}"),
        None => error.to_string(),
    };
    if let Some(local) = options.local_address {
        // hyper-util reports `NotConnected` when the family filter left no address to try.
        if kind == io::ErrorKind::NotConnected {
            let family = if local.is_ipv4() { "IPv4" } else { "IPv6" };
            message.push_str(&format!(
                " (connecting from {local}, which tries only the host's {family} addresses)"
            ));
        } else {
            message.push_str(&format!(" (connecting from {local})"));
        }
    }
    websocket_error(WsError::Io(io::Error::new(kind, message)))
}

fn websocket_error(error: WsError) -> SocketError {
    SocketError::WebSocket(Box::new(error))
}

/// The process's default TLS for `wss://`, once built (see [`default_tls`]).
static DEFAULT_TLS: OnceCell<Arc<ClientConfig>> = OnceCell::const_new();

/// The default TLS for `wss://`, built on first use (see [`connect_with`] § TLS). A failure is not
/// kept, so the next connect tries again.
async fn default_tls() -> Result<Connector, SocketError> {
    let config = DEFAULT_TLS
        .get_or_try_init(|| async {
            // On Linux the platform verifier reads the CA certificates from disk.
            tokio::task::spawn_blocking(build_default_tls)
                .await
                .unwrap_or_else(|error| {
                    Err(rustls::Error::General(format!(
                        "building the TLS configuration did not finish: {error}"
                    )))
                })
        })
        .await
        .map_err(|error| websocket_error(WsError::Tls(TlsError::Rustls(Box::new(error)))))?;
    Ok(Connector::Rustls(Arc::clone(config)))
}

/// rustls with the platform verifier, on the process-default `CryptoProvider` or aws-lc-rs.
fn build_default_tls() -> Result<Arc<ClientConfig>, rustls::Error> {
    use rustls_platform_verifier::BuilderVerifierExt;

    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth();
    Ok(Arc::new(config))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: a panic is the failure report
mod tests {
    use super::*;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::MaybeTlsStream;

    /// A local endpoint whose server runs `serve` on the first accepted TCP connection.
    async fn endpoint<F, Fut>(serve: F) -> String
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve(stream).await;
        });
        format!("ws://{address}")
    }

    #[tokio::test]
    async fn a_peer_that_never_completes_the_upgrade_times_out() {
        // Accepts the TCP connection, then holds it open without answering the upgrade.
        let url = endpoint(|stream| async move {
            let _held = stream;
            std::future::pending::<()>().await;
        })
        .await;
        let timeout = Duration::from_millis(200);

        let result = connect_with_timeout(url, timeout).await;

        assert!(
            matches!(result, Err(SocketError::ConnectTimeout { timeout: t }) if t == timeout),
            "{result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn connect_gives_up_after_the_default_connect_timeout() {
        let url = endpoint(|stream| async move {
            let _held = stream;
            std::future::pending::<()>().await;
        })
        .await;
        let started = tokio::time::Instant::now();

        let result = connect(url).await;

        assert_eq!(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs(10));
        assert!(
            matches!(
                result,
                Err(SocketError::ConnectTimeout { timeout }) if timeout == DEFAULT_CONNECT_TIMEOUT
            ),
            "{result:?}"
        );
        assert_eq!(started.elapsed(), DEFAULT_CONNECT_TIMEOUT);
    }

    #[tokio::test]
    async fn a_completed_upgrade_returns_the_connection() {
        let url = endpoint(|stream| async move {
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            // Keep the server side open until the client is done with it.
            let _ = futures::StreamExt::next(&mut websocket).await;
        })
        .await;

        let result = connect_with_timeout(url, Duration::from_secs(10)).await;

        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn the_connection_sends_small_frames_without_delay() {
        let url = endpoint(|stream| async move {
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = futures::StreamExt::next(&mut websocket).await;
        })
        .await;

        let websocket = connect_with_timeout(url, Duration::from_secs(10))
            .await
            .unwrap();

        let MaybeTlsStream::Plain(socket) = websocket.get_ref() else {
            panic!("a ws:// connection is plain TCP");
        };
        assert!(socket.nodelay().unwrap(), "TCP_NODELAY is not set");
    }

    #[tokio::test]
    async fn a_refused_upgrade_is_a_websocket_error_not_a_timeout() {
        // Answers the upgrade with a plain HTTP error, so the handshake fails at once.
        let url = endpoint(|mut stream| async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).await;
            let _ = stream
                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                .await;
        })
        .await;

        let result = connect_with_timeout(url, Duration::from_secs(10)).await;

        assert!(
            matches!(result, Err(SocketError::WebSocket(_))),
            "{result:?}"
        );
    }

    #[test]
    fn the_default_options_are_what_connect_uses() {
        let options = ConnectOptions::default();

        assert_eq!(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs(10));
        assert_eq!(options.timeout(), DEFAULT_CONNECT_TIMEOUT);
        assert_eq!(options.local_address(), None);
        assert!(options.tls.is_none());
        assert_eq!(
            format!("{options:?}"),
            "ConnectOptions { timeout: 10s, tls: \"system trust store\", local_address: None }"
        );
    }

    #[test]
    fn the_builders_set_their_option() {
        let local = IpAddr::from([127, 0, 0, 2]);
        let options = ConnectOptions::default()
            .with_timeout(Duration::from_secs(3))
            .with_local_address(local)
            .with_tls(Connector::Plain);

        assert_eq!(options.timeout(), Duration::from_secs(3));
        assert_eq!(options.local_address(), Some(local));
        assert!(matches!(options.tls, Some(Connector::Plain)));
        assert!(format!("{options:?}").contains("caller's connector"));
    }

    mod dial_target {
        use super::*;

        fn target(uri: &str) -> Result<String, WsError> {
            dial_target(&uri.parse().unwrap()).map(|uri| uri.to_string())
        }

        #[test]
        fn the_scheme_gives_the_port_a_uri_leaves_out() {
            assert_eq!(
                target("ws://example.com/feed").unwrap(),
                "http://example.com:80/"
            );
            assert_eq!(
                target("wss://example.com/feed?a=b").unwrap(),
                "http://example.com:443/"
            );
        }

        #[test]
        fn an_explicit_port_is_kept() {
            assert_eq!(
                target("wss://example.com:9443/ws").unwrap(),
                "http://example.com:9443/"
            );
        }

        #[test]
        fn an_ipv6_literal_keeps_its_brackets() {
            assert_eq!(target("ws://[::1]:8080").unwrap(), "http://[::1]:8080/");
        }

        #[test]
        fn another_scheme_is_refused_even_with_a_port() {
            for uri in ["https://example.com", "https://example.com:443/ws"] {
                assert!(
                    matches!(
                        target(uri),
                        Err(WsError::Url(UrlError::UnsupportedUrlScheme))
                    ),
                    "{uri}"
                );
            }
        }
    }

    mod dial_error {
        use super::*;

        /// A dial error whose cause is `cause`, as hyper-util's connector reports one.
        #[derive(Debug)]
        struct Dial(io::Error);

        impl fmt::Display for Dial {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("tcp connect error")
            }
        }

        impl StdError for Dial {
            fn source(&self) -> Option<&(dyn StdError + 'static)> {
                Some(&self.0)
            }
        }

        fn io_error(error: SocketError) -> io::Error {
            match error {
                SocketError::WebSocket(error) => match *error {
                    WsError::Io(error) => error,
                    other => panic!("not an I/O error: {other:?}"),
                },
                other => panic!("not a WebSocket error: {other:?}"),
            }
        }

        #[tokio::test]
        async fn a_tcp_connect_out_of_its_share_is_a_connect_timeout() {
            let options = ConnectOptions::default().with_timeout(Duration::from_secs(4));
            // As hyper-util reports its own per-address bound running out.
            let elapsed = tokio::time::timeout(Duration::ZERO, std::future::pending::<()>())
                .await
                .unwrap_err();
            let error = Dial(io::Error::new(io::ErrorKind::TimedOut, elapsed));

            let result = dial_error(&error, &options);

            assert!(
                matches!(result, SocketError::ConnectTimeout { timeout } if timeout == Duration::from_secs(4)),
                "{result:?}"
            );
        }

        #[test]
        fn the_operating_systems_timeout_stays_an_io_error() {
            let error = Dial(io::Error::from(io::ErrorKind::TimedOut));

            let error = io_error(dial_error(&error, &ConnectOptions::default()));

            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        }

        #[test]
        fn another_failure_from_a_local_address_names_only_the_address() {
            let error = Dial(io::Error::new(io::ErrorKind::ConnectionRefused, "refused"));
            let options = ConnectOptions::default().with_local_address(IpAddr::from([10, 0, 0, 7]));

            let error = io_error(dial_error(&error, &options));

            assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
            assert_eq!(
                error.to_string(),
                "tcp connect error: refused (connecting from 10.0.0.7)"
            );
        }

        #[test]
        fn another_failure_keeps_its_kind_and_cause() {
            let error = Dial(io::Error::new(io::ErrorKind::ConnectionRefused, "refused"));

            let error = io_error(dial_error(&error, &ConnectOptions::default()));

            assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
            assert_eq!(error.to_string(), "tcp connect error: refused");
        }

        #[test]
        fn a_failure_from_a_local_address_names_it_and_its_family() {
            let error = Dial(io::Error::new(
                io::ErrorKind::NotConnected,
                "Network unreachable",
            ));
            let options = ConnectOptions::default().with_local_address(IpAddr::from([0, 0, 0, 0]));

            let error = io_error(dial_error(&error, &options));

            assert_eq!(
                error.to_string(),
                "tcp connect error: Network unreachable \
                 (connecting from 0.0.0.0, which tries only the host's IPv4 addresses)"
            );
        }

        #[test]
        fn a_failure_without_a_cause_is_other() {
            #[derive(Debug)]
            struct Bare;
            impl fmt::Display for Bare {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("invalid URL, missing host")
                }
            }
            impl StdError for Bare {}
            let options = ConnectOptions::default().with_local_address("::".parse().unwrap());

            let error = io_error(dial_error(&Bare, &options));

            assert_eq!(error.kind(), io::ErrorKind::Other);
            assert_eq!(
                error.to_string(),
                "invalid URL, missing host (connecting from ::)"
            );
        }
    }

    #[tokio::test]
    async fn a_refused_tcp_connect_is_an_io_error_of_that_kind() {
        // A port nothing listens on: bind one, then close it.
        let address = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();

        let result = connect_with_timeout(format!("ws://{address}"), Duration::from_secs(10)).await;

        let Err(SocketError::WebSocket(error)) = result else {
            panic!("{result:?}");
        };
        let WsError::Io(error) = *error else {
            panic!("{error:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }

    /// Linux routes all of `127.0.0.0/8` to the loopback interface, so `127.0.0.2` is a local
    /// address the test can bind without configuring one.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_local_address_is_where_the_connection_comes_from() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (peer_tx, peer_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            let _ = peer_tx.send(peer.ip());
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = futures::StreamExt::next(&mut websocket).await;
        });
        let options = ConnectOptions::default().with_local_address(IpAddr::from([127, 0, 0, 2]));

        let result = connect_with(format!("ws://{address}"), &options).await;

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(peer_rx.await.unwrap(), IpAddr::from([127, 0, 0, 2]));
    }

    #[tokio::test]
    async fn a_local_address_of_the_other_family_leaves_nothing_to_dial() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let options = ConnectOptions::default().with_local_address("::".parse().unwrap());

        let result = connect_with(format!("ws://{address}"), &options).await;

        let Err(SocketError::WebSocket(error)) = result else {
            panic!("{result:?}");
        };
        assert!(
            error.to_string().contains("only the host's IPv6 addresses"),
            "{error}"
        );
        // Nothing reached the listener.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    /// Resolves every name to `addresses`, in order, so a test can give a host several.
    #[cfg(target_os = "linux")]
    #[derive(Clone)]
    struct Addresses(Vec<SocketAddr>);

    #[cfg(target_os = "linux")]
    impl Service<Name> for Addresses {
        type Response = std::vec::IntoIter<SocketAddr>;
        type Error = io::Error;
        type Future = std::future::Ready<Result<Self::Response, io::Error>>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), io::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: Name) -> Self::Future {
            std::future::ready(Ok(self.0.clone().into_iter()))
        }
    }

    /// An address that drops the SYN of a new connection: a listener whose accept queue the
    /// returned connections fill. Linux drops a SYN to a full queue rather than refusing it.
    #[cfg(target_os = "linux")]
    async fn black_hole(address: SocketAddr) -> (tokio::net::TcpListener, Vec<TcpStream>) {
        let socket = if address.is_ipv4() {
            tokio::net::TcpSocket::new_v4()
        } else {
            tokio::net::TcpSocket::new_v6()
        }
        .unwrap();
        socket.bind(address).unwrap();
        let listener = socket.listen(1).unwrap();
        let mut queued = Vec::new();
        loop {
            match tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(address))
                .await
            {
                Ok(connected) => queued.push(connected.unwrap()),
                // This SYN was dropped: the queue is full.
                Err(_elapsed) => return (listener, queued),
            }
            assert!(queued.len() < 64, "the accept queue never filled");
        }
    }

    /// A WebSocket server on `address` that completes one upgrade.
    #[cfg(target_os = "linux")]
    async fn upgrade_server(address: SocketAddr) {
        let listener = TcpListener::bind(address).await.unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = futures::StreamExt::next(&mut websocket).await;
        });
    }

    /// Linux only, for [`black_hole`] and the second loopback address `127.0.0.2`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_unresponsive_address_leaves_time_for_the_next_one_of_its_family() {
        let live = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = live.local_addr().unwrap().port();
        drop(live);
        let silent = SocketAddr::from(([127, 0, 0, 2], port));
        let _black_hole = black_hole(silent).await;
        upgrade_server(SocketAddr::from(([127, 0, 0, 1], port))).await;
        let options = ConnectOptions::default().with_timeout(Duration::from_secs(4));
        let started = std::time::Instant::now();

        let result = establish_via(
            format!("ws://venue.test:{port}"),
            &options,
            Addresses(vec![silent, SocketAddr::from(([127, 0, 0, 1], port))]),
        )
        .await;

        // The first address has its half of the timeout (2 s), then the second connects, well
        // before the whole timeout.
        assert!(result.is_ok(), "{result:?}");
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(1900), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(3500), "{elapsed:?}");
    }

    /// Linux only, for [`black_hole`]. Skipped on a host without the IPv6 loopback address.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_unresponsive_ipv6_address_lets_ipv4_connect_after_the_happy_eyeballs_delay() {
        if std::net::TcpListener::bind("[::1]:0").is_err() {
            eprintln!("skipped: no IPv6 loopback address on this host");
            return;
        }
        let live = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = live.local_addr().unwrap().port();
        drop(live);
        let silent = SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port));
        let _black_hole = black_hole(silent).await;
        upgrade_server(SocketAddr::from(([127, 0, 0, 1], port))).await;
        let options = ConnectOptions::default().with_timeout(Duration::from_secs(10));
        let started = std::time::Instant::now();

        let result = establish_via(
            format!("ws://venue.test:{port}"),
            &options,
            Addresses(vec![silent, SocketAddr::from(([127, 0, 0, 1], port))]),
        )
        .await;

        // IPv6, listed first, is tried alone for the delay; then IPv4 joins and connects, long
        // before IPv6's own bound (the whole timeout, its only address) runs out.
        assert!(result.is_ok(), "{result:?}");
        let elapsed = started.elapsed();
        // The delay the REST clients use too (hyper-util's default).
        assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(2500), "{elapsed:?}");
    }

    /// A local endpoint that records the first bytes a client sends (a TLS ClientHello for
    /// `wss://`), then closes the connection.
    async fn hello_recorder() -> (
        std::net::SocketAddr,
        tokio::sync::oneshot::Receiver<Vec<u8>>,
    ) {
        use tokio::io::AsyncReadExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (hello_tx, hello_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut hello = vec![0_u8; 4096];
            let read = stream.read(&mut hello).await.unwrap();
            hello.truncate(read);
            let _ = hello_tx.send(hello);
        });
        (address, hello_rx)
    }

    /// What [`hello_recorder`] received, failing the test if nothing connected to it.
    async fn received(hello: tokio::sync::oneshot::Receiver<Vec<u8>>) -> Vec<u8> {
        tokio::time::timeout(Duration::from_secs(5), hello)
            .await
            .expect("nothing connected to the endpoint")
            .unwrap()
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle)
    }

    #[tokio::test]
    async fn a_callers_tls_connector_makes_the_handshake() {
        let (address, hello) = hello_recorder().await;
        // A protocol name only this configuration offers, to find in the ClientHello.
        let mut config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
        config.alpn_protocols = vec![b"rustrade-test".to_vec()];
        let options = ConnectOptions::default().with_tls(Connector::Rustls(Arc::new(config)));

        let result = connect_with(format!("wss://localhost:{}", address.port()), &options).await;

        assert!(
            matches!(result, Err(SocketError::WebSocket(_))),
            "{result:?}"
        );
        let hello = received(hello).await;
        assert_eq!(hello.first(), Some(&0x16), "not a TLS handshake record");
        assert!(
            contains(&hello, b"rustrade-test"),
            "the caller's ALPN is missing"
        );
    }

    #[tokio::test]
    async fn wss_without_a_connector_makes_the_default_tls_handshake() {
        let (address, hello) = hello_recorder().await;

        let result = connect_with_timeout(
            format!("wss://localhost:{}", address.port()),
            Duration::from_secs(10),
        )
        .await;

        assert!(
            matches!(result, Err(SocketError::WebSocket(_))),
            "{result:?}"
        );
        let hello = received(hello).await;
        assert_eq!(hello.first(), Some(&0x16), "not a TLS handshake record");
        assert!(contains(&hello, b"localhost"), "no server name sent");
        assert!(!contains(&hello, b"rustrade-test"));
        // tokio-tungstenite's own TLS (with no connector) would send the same ClientHello.
        assert!(DEFAULT_TLS.initialized(), "the default TLS was not used");
    }

    #[test]
    fn the_default_tls_builds_on_the_platform_verifier() {
        // CI's hosts and developer machines have system CA certificates.
        let config = build_default_tls().unwrap();

        assert!(
            config.alpn_protocols.is_empty(),
            "a WebSocket upgrades HTTP/1.1"
        );
    }
}
