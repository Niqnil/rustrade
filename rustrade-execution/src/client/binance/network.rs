//! The caller's [`NetworkOptions`] on the connections binance-sdk opens for the Binance clients.
//!
//! A client's configuration holds the options, refused at once (in `with_network`) when the
//! client cannot apply one. What each of binance-sdk's two transports takes:
//!
//! - **REST**: the local address, the TLS configuration and the connect timeout, all on the reqwest
//!   `ClientBuilder` its [`HttpAgent`](binance_sdk::common::config::HttpAgent) hands over
//!   ([`apply_rest`]). The TLS is the caller's, offering only `http/1.1` over ALPN, in place of this
//!   crate's own ([`tls`](super::tls)).
//! - **WebSocket API**: the TLS configuration through the SDK's
//!   [`AgentConnector`] ([`ws_agent`]), and the local
//!   address through its [handshake hook](WebsocketHandshakeFn)
//!   ([`ws_handshake`]), which dials as `rustrade_integration`'s WebSocket connect does. The connect
//!   timeout is refused ([`SDK_WEBSOCKET_OPTIONS`]), as a choice: the SDK ends every handshake at a
//!   fixed 10 s, so a value above that could not be honoured, and one option that holds on every
//!   connection of a client is simpler to state than one that holds on some.

use binance_sdk::common::config::{AgentConnector, WebsocketHandshakeFn, WebsocketHandshakeResult};
use rustls::ClientConfig;
use rustrade_integration::{
    error::SocketError,
    protocol::{
        network::{NetworkOption, NetworkOptions},
        websocket::dial,
    },
};
use std::{io, net::IpAddr, sync::Arc};
use tokio_tungstenite026::{
    Connector, client_async_tls_with_config,
    tungstenite::{Error as WsError, handshake::client::Request, protocol::WebSocketConfig},
};

/// The options a client that uses binance-sdk's WebSocket API applies: its handshake time is the
/// SDK's own (see the module docs).
pub(super) const SDK_WEBSOCKET_OPTIONS: [NetworkOption; 2] =
    [NetworkOption::LocalAddress, NetworkOption::Tls];

/// The options the margin client applies: its connections are REST and a WebSocket it dials
/// itself, which take every option.
pub(super) const MARGIN_OPTIONS: [NetworkOption; 3] = [
    NetworkOption::LocalAddress,
    NetworkOption::Tls,
    NetworkOption::ConnectTimeout,
];

/// `builder` HTTP/1.1 only, with `options` applied: the local address and connect timeout when
/// set, and the TLS configuration of `options`, or else this crate's own (see
/// [`BinanceTls`](super::tls::BinanceTls)).
pub(super) fn apply_rest(
    options: &NetworkOptions,
    mut builder: reqwest012::ClientBuilder,
) -> reqwest012::ClientBuilder {
    if let Some(address) = options.local_address() {
        builder = builder.local_address(address);
    }
    if let Some(timeout) = options.connect_timeout() {
        builder = builder.connect_timeout(timeout);
    }
    match options.http1_tls() {
        // HTTP/1.1 only, as in [`BinanceTls::apply_rest`](super::tls::BinanceTls::apply_rest).
        Some(config) => builder
            .http1_only()
            .use_preconfigured_tls(ClientConfig::clone(&config)),
        None => super::tls::BinanceTls::apply_rest(super::tls::BinanceTls::get(), builder),
    }
}

/// The TLS binance-sdk's WebSocket connects with: the caller's, or this crate's, or `None` to keep
/// the SDK's own where this crate's cannot be built.
pub(super) fn ws_agent(options: &NetworkOptions) -> Option<AgentConnector> {
    match options.http1_tls() {
        Some(config) => Some(AgentConnector(Connector::Rustls(config))),
        None => super::tls::BinanceTls::ws_connector(),
    }
}

/// The handshake binance-sdk's WebSocket takes in place of its own, connecting from the options'
/// local address, or `None` when none is set.
pub(super) fn ws_handshake(options: &NetworkOptions) -> Option<WebsocketHandshakeFn> {
    let local = options.local_address()?;
    // The SDK's `disable_nagle` is always `false`; the dial turns `TCP_NODELAY` on.
    Some(Arc::new(
        move |request, config, _disable_nagle, connector| {
            Box::pin(handshake_from(local, request, config, connector))
        },
    ))
}

/// The WebSocket handshake of `request`, over a TCP connection made as
/// [`dial`] makes it, from `local`.
async fn handshake_from(
    local: IpAddr,
    request: Request,
    config: Option<WebSocketConfig>,
    connector: Option<Connector>,
) -> WebsocketHandshakeResult {
    let options = NetworkOptions::default().with_local_address(local);
    let stream = dial(request.uri(), &options).await.map_err(dial_failure)?;
    client_async_tls_with_config(request, stream, config, connector).await
}

/// A failed dial as the I/O error binance-sdk's handshake reports (the dial's own error is of
/// another tokio-tungstenite major, so it is carried by its kind and text).
fn dial_failure(error: SocketError) -> WsError {
    use rustrade_integration::protocol::websocket::WsError as DialError;
    WsError::Io(match error {
        SocketError::WebSocket(error) => match *error {
            DialError::Io(error) => error,
            other => io::Error::other(other.to_string()),
        },
        // A connect that ran out of its share of the timeout.
        other => io::Error::new(io::ErrorKind::TimedOut, other.to_string()),
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)] // Test code: panics on bad input are acceptable
pub(in crate::client::binance) mod tests {
    use super::*;
    use crate::client::binance::{BinanceMarginConfig, BinanceSpotConfig};
    use crate::margin::MarginEffect;
    use std::{net::Ipv4Addr, time::Duration};
    use tokio::{io::AsyncReadExt, net::TcpListener};

    fn loopback_2() -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))
    }

    pub(in crate::client::binance) fn tls_offering(alpn: &[&[u8]]) -> Arc<ClientConfig> {
        let mut config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        Arc::new(config)
    }

    #[test]
    fn the_spot_client_refuses_a_connect_timeout_and_takes_the_other_options() {
        let spot = || BinanceSpotConfig::new("key".into(), "secret".into());
        let timeout = NetworkOptions::default().with_connect_timeout(Duration::from_secs(3));

        let error = spot().with_network(timeout).unwrap_err();
        assert_eq!(error.option, NetworkOption::ConnectTimeout);
        assert_eq!(error.connection, "BinanceSpot");

        let options = NetworkOptions::default()
            .with_local_address(loopback_2())
            .with_tls(tls_offering(&[]));
        let config = spot().with_network(options).unwrap();
        assert_eq!(config.network().local_address(), Some(loopback_2()));
    }

    #[test]
    fn the_margin_client_takes_every_option() {
        let options = NetworkOptions::default()
            .with_local_address(loopback_2())
            .with_tls(tls_offering(&[]))
            .with_connect_timeout(Duration::from_secs(3));

        let config = BinanceMarginConfig::new(
            "key".into(),
            "secret".into(),
            false,
            false,
            Vec::new(),
            MarginEffect::default(),
            true,
        )
        .with_network(options.clone())
        .unwrap();

        assert_eq!(
            config.network().connect_timeout(),
            options.connect_timeout()
        );
    }

    #[test]
    fn a_callers_tls_reaches_the_websocket_with_only_http_1_1() {
        let options = NetworkOptions::default().with_tls(tls_offering(&[b"h2", b"http/1.1"]));

        let Some(AgentConnector(Connector::Rustls(config))) = ws_agent(&options) else {
            panic!("no rustls connector");
        };

        assert_eq!(config.alpn_protocols, [b"http/1.1".to_vec()]);
    }

    /// Linux routes all of 127.0.0.0/8 to the loopback, so a client can bind 127.0.0.2.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_rest_client_connects_from_the_local_address() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = tokio::spawn(async move { listener.accept().await.unwrap().1 });
        let options = NetworkOptions::default().with_local_address(loopback_2());
        let client = apply_rest(&options, reqwest012::Client::builder().no_proxy())
            .build()
            .unwrap();

        // The listener never answers: only the connection matters.
        let _ = client
            .get(format!("http://127.0.0.1:{port}/"))
            .timeout(Duration::from_millis(500))
            .send()
            .await;

        let peer = tokio::time::timeout(Duration::from_secs(5), peer)
            .await
            .expect("nothing connected")
            .unwrap();
        assert_eq!(peer.ip(), loopback_2());
    }

    /// A configuration's REST client, built with `network`, makes its connection from `local`:
    /// the address a listener on 127.0.0.1 sees. For the clients' own tests of their wiring.
    /// The REST client follows the proxy environment variables, so a host that routes loopback
    /// through a proxy sees the proxy's address instead.
    #[cfg(target_os = "linux")]
    pub(in crate::client::binance) async fn rest_peer_ip(
        builder: binance_sdk::common::config::ConfigurationRestApiBuilder,
    ) -> IpAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = tokio::spawn(async move { listener.accept().await.unwrap().1 });
        let config = builder
            .base_path(format!("http://127.0.0.1:{port}"))
            .timeout(500)
            .retries(0)
            .build()
            .unwrap();

        // The listener never answers: only the connection matters.
        let _ = binance_sdk::common::utils::send_request::<serde_json::Value>(
            &config,
            "/api/v3/time",
            reqwest::Method::GET,
            std::collections::BTreeMap::new(),
            std::collections::BTreeMap::new(),
            None,
            false,
        )
        .await;

        tokio::time::timeout(Duration::from_secs(5), peer)
            .await
            .expect("nothing connected")
            .unwrap()
            .ip()
    }

    /// The connect timeout bounds a REST connection that never completes its TLS handshake.
    #[tokio::test]
    async fn the_connect_timeout_bounds_a_rest_connection() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // Accepts and says nothing, so the TLS handshake never completes.
        let held = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _stream = stream;
            std::future::pending::<()>().await;
        });
        let options = NetworkOptions::default()
            .with_tls(tls_offering(&[]))
            .with_connect_timeout(Duration::from_millis(200));
        let client = apply_rest(&options, reqwest012::Client::builder().no_proxy())
            .build()
            .unwrap();
        let started = std::time::Instant::now();

        let error = client
            .get(format!("https://localhost:{port}/"))
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .unwrap_err();

        assert!(error.is_connect() && error.is_timeout(), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(10));
        held.abort();
    }

    #[tokio::test]
    async fn a_rest_client_makes_the_callers_tls_handshake_offering_only_http_1_1() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let recorder = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut hello = vec![0_u8; 4096];
            let read = stream.read(&mut hello).await.unwrap();
            hello.truncate(read);
            hello
        });
        let options = NetworkOptions::default().with_tls(tls_offering(&[b"h2", b"http/1.1"]));
        let client = apply_rest(&options, reqwest012::Client::builder().no_proxy())
            .build()
            .unwrap();

        let result = client
            .get(format!("https://localhost:{port}/"))
            .timeout(Duration::from_secs(5))
            .send()
            .await;

        assert!(result.is_err(), "{result:?}");
        let hello = tokio::time::timeout(Duration::from_secs(5), recorder)
            .await
            .expect("nothing connected")
            .unwrap();
        // The ALPN extension (type 0x0010) holding exactly one name, `http/1.1`: no `h2`.
        let mut alpn = vec![0x00, 0x10, 0x00, 0x0b, 0x00, 0x09, 0x08];
        alpn.extend_from_slice(b"http/1.1");
        assert!(
            hello.windows(alpn.len()).any(|window| window == alpn),
            "the ALPN extension is not exactly [http/1.1]: {hello:02x?}"
        );
    }

    async fn handshake(options: &NetworkOptions, url: String) -> Option<WebsocketHandshakeResult> {
        use tokio_tungstenite026::tungstenite::client::IntoClientRequest;
        let handshake = ws_handshake(options)?;
        Some(handshake(url.into_client_request().unwrap(), None, true, None).await)
    }

    /// As for `a_rest_client_connects_from_the_local_address`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_websocket_handshake_connects_from_the_local_address() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            tokio_tungstenite026::accept_async(stream).await.unwrap();
            peer
        });
        let options = NetworkOptions::default().with_local_address(loopback_2());

        let result = handshake(&options, format!("ws://127.0.0.1:{port}/"))
            .await
            .unwrap();

        assert!(result.is_ok(), "{:?}", result.err());
        let peer = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("nothing connected")
            .unwrap();
        assert_eq!(peer.ip(), loopback_2());
    }

    #[tokio::test]
    async fn a_host_with_no_address_of_the_local_addresss_family_fails_the_handshake() {
        // An IPv6 literal needs no IPv6 on this host: it only has to be of the wrong family.
        let options = NetworkOptions::default().with_local_address(loopback_2());

        let result = handshake(&options, "ws://[::1]:9/".to_owned())
            .await
            .unwrap();

        let Err(WsError::Io(error)) = result else {
            panic!("expected an I/O error: {:?}", result.err());
        };
        assert!(
            error.to_string().contains("connecting from 127.0.0.2"),
            "{error}"
        );
        assert_eq!(error.kind(), io::ErrorKind::NotConnected, "{error}");
    }

    #[test]
    fn a_connect_timeout_fails_the_handshake_as_a_timed_out_io_error() {
        let failure = dial_failure(SocketError::ConnectTimeout {
            timeout: Duration::from_secs(1),
        });

        let WsError::Io(error) = failure else {
            panic!("expected an I/O error: {failure:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn no_local_address_leaves_the_sdks_own_handshake() {
        assert!(ws_handshake(&NetworkOptions::default()).is_none());
    }
}
