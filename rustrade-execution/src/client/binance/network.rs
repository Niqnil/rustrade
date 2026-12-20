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
//!   ([`ws_handshake`]), which dials from that address. The connect timeout is not applied: the SDK
//!   ends every handshake at a fixed 10 s, which a caller's value could only shorten, so a client
//!   that uses the SDK's WebSocket refuses the option ([`SDK_WEBSOCKET_OPTIONS`]).

use binance_sdk::common::config::{AgentConnector, WebsocketHandshakeFn, WebsocketHandshakeResult};
use rustls::ClientConfig;
use rustrade_integration::protocol::network::{NetworkOption, NetworkOptions};
use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};
use tokio::net::{TcpSocket, TcpStream, lookup_host};
use tokio_tungstenite026::{
    Connector, client_async_tls_with_config,
    tungstenite::{
        Error as WsError, handshake::client::Request, http::Uri, protocol::WebSocketConfig,
    },
};

/// The options a client that uses binance-sdk's WebSocket API applies: its handshake time is the
/// SDK's own (see the module docs).
pub(super) const SDK_WEBSOCKET_OPTIONS: [NetworkOption; 2] =
    [NetworkOption::LocalAddress, NetworkOption::Tls];

/// The options a client whose connections are all REST, or its own WebSocket, applies.
pub(super) const ALL_OPTIONS: [NetworkOption; 3] = [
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
    Some(Arc::new(
        move |request, config, disable_nagle, connector| {
            Box::pin(handshake_from(
                local,
                request,
                config,
                disable_nagle,
                connector,
            ))
        },
    ))
}

/// The WebSocket handshake of `request`, over a TCP connection made from `local`: only to the
/// host's addresses of `local`'s family, in the resolver's order, each tried in turn.
async fn handshake_from(
    local: IpAddr,
    request: Request,
    config: Option<WebSocketConfig>,
    disable_nagle: bool,
    connector: Option<Connector>,
) -> WebsocketHandshakeResult {
    let stream = dial_from(local, &request).await.map_err(WsError::Io)?;
    if disable_nagle {
        stream.set_nodelay(true).map_err(WsError::Io)?;
    }
    client_async_tls_with_config(request, stream, config, connector).await
}

/// A TCP connection to `request`'s host, made from `local`.
async fn dial_from(local: IpAddr, request: &Request) -> io::Result<TcpStream> {
    let uri = request.uri();
    let host = uri
        .host()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("no host in {uri}")))?;
    // A URI keeps an IPv6 literal's brackets, which the resolver does not take.
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = port_of(uri);
    let mut last = None;
    for address in lookup_host((host, port))
        .await?
        .filter(|address| address.is_ipv4() == local.is_ipv4())
    {
        match connect_from(local, address).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("{host} has no address of the family of the local address {local}"),
        )
    }))
}

/// The port `uri` names, or its scheme's default: 80 for `ws`, 443 otherwise.
fn port_of(uri: &Uri) -> u16 {
    uri.port_u16().unwrap_or(match uri.scheme_str() {
        Some("ws") => 80,
        _ => 443,
    })
}

/// A TCP connection to `address`, from `local`.
async fn connect_from(local: IpAddr, address: SocketAddr) -> io::Result<TcpStream> {
    let socket = if local.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.bind(SocketAddr::new(local, 0))?;
    socket.connect(address).await
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::client::binance::{BinanceMarginConfig, BinanceSpotConfig};
    use crate::margin::MarginEffect;
    use std::{net::Ipv4Addr, time::Duration};
    use tokio::{io::AsyncReadExt, net::TcpListener};

    fn loopback_2() -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))
    }

    fn tls_offering(alpn: &[&[u8]]) -> Arc<ClientConfig> {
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
        assert_eq!(error.kind(), io::ErrorKind::AddrNotAvailable);
    }

    #[test]
    fn a_uri_without_a_port_takes_its_schemes_default() {
        let port = |uri: &str| port_of(&uri.parse().unwrap());

        assert_eq!(port("ws://example.com/feed"), 80);
        assert_eq!(port("wss://example.com/feed"), 443);
        assert_eq!(port("wss://example.com:9443/feed"), 9443);
    }

    #[test]
    fn no_local_address_leaves_the_sdks_own_handshake() {
        assert!(ws_handshake(&NetworkOptions::default()).is_none());
    }
}
