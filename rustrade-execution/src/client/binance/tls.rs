//! The TLS this crate hands binance-sdk for its REST client and its WebSocket.
//!
//! binance-sdk's own default is the system OpenSSL (its `openssl-tls` feature), which offers a
//! post-quantum key exchange only where that OpenSSL is 3.5 or newer, and never on macOS. Both of
//! the SDK's transports take a TLS from the caller instead: the REST client through the
//! [`HttpAgent`](binance_sdk::common::config::HttpAgent) its configuration applies last to the
//! reqwest `ClientBuilder`, the WebSocket through the
//! [`AgentConnector`](binance_sdk::common::config::AgentConnector) it passes to every handshake.
//! This module builds that TLS once per process:
//!
//! - **rustls with aws-lc-rs**, with the hybrid `X25519MLKEM768` key exchange moved first, so the
//!   first key share a server sees is post-quantum on every host. rustls sends its X25519 half as
//!   a second share, so a TLS 1.3 server without the hybrid group still answers in one round trip.
//!   A server that lacks it, or speaks only TLS 1.2, gets a classical exchange.
//! - **The system's trust store**, through the platform verifier: the certificates the SDK's
//!   OpenSSL path trusted, including a CA an organisation installs on its hosts.
//! - **ALPN** `h2`, `http/1.1` for REST, as reqwest offers them on its native path; none for the
//!   WebSocket, which upgrades an HTTP/1.1 connection.
//!
//! # When it cannot be built
//! The platform verifier fails when the host has no readable CA certificate. The clients then keep
//! the SDK's default TLS, as they did before this module existed, and one `error!` says so: that
//! TLS is no worse than it was, and its connections fail or succeed on their own terms. The SDK's
//! OpenSSL stays linked either way, since binance-sdk enables it unconditionally for its
//! WebSocket.

use rustls::{ClientConfig, NamedGroup, crypto::CryptoProvider};
use std::sync::{Arc, OnceLock};
use tokio_tungstenite026::Connector;
use tracing::error;

/// The ALPN protocols the REST client offers.
const REST_ALPN: [&[u8]; 2] = [b"h2", b"http/1.1"];

/// The two TLS configurations, for REST and for the WebSocket. They differ only in ALPN.
#[derive(Debug)]
pub(super) struct BinanceTls {
    /// For the REST client: handed by value to reqwest's `use_preconfigured_tls` for each client
    /// the SDK builds.
    pub(super) rest: ClientConfig,
    /// For the WebSocket, shared by every handshake.
    pub(super) ws: Arc<ClientConfig>,
}

impl BinanceTls {
    /// The process's TLS for binance-sdk, built on first use, or `None` when it could not be built
    /// (see the module docs), which is logged once.
    pub(super) fn get() -> Option<&'static Self> {
        static TLS: OnceLock<Option<BinanceTls>> = OnceLock::new();
        TLS.get_or_init(|| match Self::build() {
            Ok(tls) => Some(tls),
            Err(err) => {
                error!(
                    %err,
                    "Binance: cannot build the post-quantum TLS (no system CA certificate?); \
                     binance-sdk keeps its default TLS"
                );
                None
            }
        })
        .as_ref()
    }

    /// The WebSocket's TLS as the connector binance-sdk takes, or `None` to keep the SDK's own.
    pub(super) fn ws_connector() -> Option<binance_sdk::common::config::AgentConnector> {
        Self::get().map(|tls| {
            binance_sdk::common::config::AgentConnector(Connector::Rustls(Arc::clone(&tls.ws)))
        })
    }

    fn build() -> Result<Self, rustls::Error> {
        use rustls_platform_verifier::BuilderVerifierExt;

        let ws = ClientConfig::builder_with_provider(Arc::new(post_quantum_first()))
            .with_safe_default_protocol_versions()?
            .with_platform_verifier()?
            .with_no_client_auth();
        let mut rest = ws.clone();
        rest.alpn_protocols = REST_ALPN.iter().map(|protocol| protocol.to_vec()).collect();
        Ok(Self {
            rest,
            ws: Arc::new(ws),
        })
    }
}

/// aws-lc-rs's default provider with `X25519MLKEM768` moved to the front of its key exchange
/// groups, the others kept in their order.
///
/// The client sends a key share for the first group only, so the order is what makes the
/// exchange post-quantum against a server that supports it, without a second round trip.
/// Set here rather than by rustls's `prefer-post-quantum` feature, whose default has changed
/// between rustls releases and which would apply to every rustls user in a downstream build.
fn post_quantum_first() -> CryptoProvider {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    // Stable, so the classical groups keep their relative order.
    provider
        .kx_groups
        .sort_by_key(|group| group.name() != NamedGroup::X25519MLKEM768);
    provider
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn the_post_quantum_group_comes_first_and_the_classical_ones_keep_their_order() {
        let default = rustls::crypto::aws_lc_rs::default_provider();
        let names = |provider: &CryptoProvider| {
            provider
                .kx_groups
                .iter()
                .map(|group| group.name())
                .collect::<Vec<_>>()
        };

        let reordered = names(&post_quantum_first());

        assert_eq!(reordered.first(), Some(&NamedGroup::X25519MLKEM768));
        let classical = |names: Vec<NamedGroup>| {
            names
                .into_iter()
                .filter(|name| *name != NamedGroup::X25519MLKEM768)
                .collect::<Vec<_>>()
        };
        assert_eq!(classical(reordered.clone()), classical(names(&default)));
        assert_eq!(reordered.len(), default.kx_groups.len());
    }

    /// What a ClientHello offers: the groups of its key shares, in order, and its ALPN protocols.
    #[derive(Debug, PartialEq)]
    struct Offered {
        key_shares: Vec<u16>,
        alpn: Vec<Vec<u8>>,
    }

    /// The key shares the crate's TLS sends, as named on the wire: `X25519MLKEM768`, then its
    /// X25519 half, which rustls adds at no cost so that a TLS 1.3 server without the hybrid group
    /// answers without a second round trip.
    const KEY_SHARES: [u16; 2] = [0x11ec, 0x001d];

    /// Reads the first TLS record from the next connection on `listener`, a ClientHello, then
    /// drops the connection, so the client's request fails after sending it.
    async fn capture_client_hello(listener: tokio::net::TcpListener) -> Offered {
        use tokio::io::AsyncReadExt as _;

        let (mut socket, _) = listener.accept().await.expect("a connection");
        let mut header = [0_u8; 5];
        socket
            .read_exact(&mut header)
            .await
            .expect("a record header");
        assert_eq!(header[0], 0x16, "a handshake record");
        let mut record = vec![0_u8; usize::from(u16::from_be_bytes([header[3], header[4]]))];
        socket.read_exact(&mut record).await.expect("the record");
        parse_client_hello(&record)
    }

    /// The parts of a ClientHello handshake message that [`Offered`] holds.
    fn parse_client_hello(message: &[u8]) -> Offered {
        let u16_at = |at: usize| u16::from_be_bytes([message[at], message[at + 1]]);
        assert_eq!(message[0], 0x01, "a ClientHello");
        // Type (1), length (3), version (2), random (32), then the session id.
        let mut at = 38;
        at += 1 + usize::from(message[at]);
        at += 2 + usize::from(u16_at(at)); // cipher suites
        at += 1 + usize::from(message[at]); // compression methods
        let end = at + 2 + usize::from(u16_at(at));
        at += 2;
        let (mut key_shares, mut alpn) = (None, Vec::new());
        while at < end {
            let (kind, len) = (u16_at(at), usize::from(u16_at(at + 2)));
            let data = at + 4;
            match kind {
                // key_share: the list's length, then entries of group, key length and key.
                0x0033 => {
                    let mut groups = Vec::new();
                    let mut entry = data + 2;
                    while entry < data + len {
                        groups.push(u16_at(entry));
                        entry += 4 + usize::from(u16_at(entry + 2));
                    }
                    key_shares = Some(groups);
                }
                // ALPN: the list's length, then length-prefixed protocol names.
                0x0010 => {
                    let mut name = data + 2;
                    while name < data + len {
                        let name_len = usize::from(message[name]);
                        alpn.push(message[name + 1..name + 1 + name_len].to_vec());
                        name += 1 + name_len;
                    }
                }
                _ => {}
            }
            at = data + len;
        }
        Offered {
            key_shares: key_shares.expect("a key share extension"),
            alpn,
        }
    }

    /// binance-sdk's own REST client, built through the crate's agent, opens with this crate's TLS:
    /// a post-quantum first key share and `h2`, `http/1.1`. Its OpenSSL default would offer
    /// neither the hybrid group first nor, on most hosts, the group at all.
    #[tokio::test]
    async fn the_sdk_rest_client_offers_a_post_quantum_key_share_first() {
        use binance_sdk::{common::config::ConfigurationRestApi, spot::SpotRestApi};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = tokio::spawn(capture_client_hello(listener));
        let rest = SpotRestApi::from_config(
            ConfigurationRestApi::builder()
                .base_path(format!("https://127.0.0.1:{port}"))
                .agent(crate::client::binance::shared::rest_agent())
                .retries(0)
                .build()
                .unwrap(),
        );

        let _refused = rest.ping().await;

        assert_eq!(
            captured.await.unwrap(),
            Offered {
                key_shares: KEY_SHARES.to_vec(),
                alpn: vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            }
        );
    }

    /// binance-sdk's WebSocket, given the crate's connector, opens with this crate's TLS: a
    /// post-quantum first key share and no ALPN.
    #[tokio::test]
    async fn the_sdk_websocket_offers_a_post_quantum_key_share_first() {
        use binance_sdk::common::{config::ConfigurationWebsocketApi, websocket::WebsocketApi};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = tokio::spawn(capture_client_hello(listener));
        let config = ConfigurationWebsocketApi::builder()
            .api_key("key")
            .api_secret("secret")
            .ws_url(format!("wss://127.0.0.1:{port}"))
            .agent(BinanceTls::ws_connector().expect("the test host has system CA certificates"))
            .build()
            .unwrap();

        let _refused = WebsocketApi::new(config, vec![]).connect().await;

        assert_eq!(
            captured.await.unwrap(),
            Offered {
                key_shares: KEY_SHARES.to_vec(),
                alpn: vec![],
            }
        );
    }

    #[test]
    fn rest_offers_h2_and_http1_and_the_websocket_offers_no_alpn() {
        let tls = BinanceTls::get().expect("the test host has system CA certificates");

        assert_eq!(
            tls.rest.alpn_protocols,
            [b"h2".to_vec(), b"http/1.1".to_vec()]
        );
        assert!(tls.ws.alpn_protocols.is_empty());
    }
}
