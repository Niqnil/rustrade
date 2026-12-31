//! The TLS this crate hands binance-sdk for its REST client and its WebSocket.
//!
//! binance-sdk is built with its `rustls-tls-aws-lc-rs` feature, not its default system OpenSSL.
//! That feature's own TLS takes the process's default rustls provider, which the SDK sets to
//! aws-lc-rs when none is set, and verifies against a compiled-in root bundle (REST) or the
//! system's roots plus that bundle (WebSocket). Both of the SDK's transports take a TLS from the
//! caller instead: the REST client through the
//! [`HttpAgent`](binance_sdk::common::config::HttpAgent) its configuration applies last to the
//! reqwest `ClientBuilder`, the WebSocket through the
//! [`AgentConnector`](binance_sdk::common::config::AgentConnector) it passes to every handshake.
//! This module builds that TLS once per process:
//!
//! - **rustls with aws-lc-rs**, with the hybrid `X25519MLKEM768` key exchange moved first and
//!   X25519 second, so the first key share a new server sees is post-quantum. rustls sends the
//!   hybrid's X25519 half as a second share, so a TLS 1.3 server without the hybrid group still
//!   answers in one round trip. A server that lacks it, or speaks only TLS 1.2, gets a classical
//!   exchange. rustls remembers the group a TLS 1.3 server chose, and on later connections to it
//!   sends that group's share in place of this pair (up to 0.23.48, a remembered hybrid still
//!   carries its X25519 half).
//! - **No P-256** (`SECP256R1`) among the key exchange groups. A server chooses from the groups it
//!   is offered, and Binance's production spot WebSocket API, which speaks only TLS 1.2, chose
//!   P-256 whenever it was there. Without it, that host chooses P-384. A host that supports none of
//!   the groups left (the hybrid, X25519 and P-384) is refused at the handshake. So is one that
//!   speaks only TLS 1.2 and presents an ECDSA P-256 certificate: in TLS 1.2 this list also limits
//!   the curve of the server's certificate (RFC 8422, section 5.1).
//! - **The system's trust store**, through the platform verifier, including a CA an organisation
//!   installs on its hosts.
//! - **ALPN** `http/1.1` for REST and none for the WebSocket, which upgrades an HTTP/1.1
//!   connection. REST stays on HTTP/1.1 (the REST client is HTTP/1.1 only, with this TLS or
//!   without it, since the SDK's own default would offer `h2`): HTTP/2 would carry order traffic
//!   with failure modes (`GOAWAY`, stream resets, one connection shared by every request) the
//!   clients' handling of an unknown outcome was not written for.
//!
//! # Built once per process
//! The configuration is built on first use, when the first Binance client is constructed, and
//! kept for the process's life. On Linux the platform verifier reads the system's CA certificates
//! then, from disk, so a certificate installed later is trusted only after a restart; on macOS and
//! Windows it asks the operating system's store at each handshake.
//!
//! # When it cannot be built
//! The platform verifier fails when the host has no readable CA certificate. The clients then keep
//! the SDK's default TLS (above; REST still HTTP/1.1 only), and one `error!` says so: its
//! connections fail or succeed on their own terms, and offer P-256 where the process's default
//! provider does, as aws-lc-rs's does. The failure, like the configuration, holds
//! for the process's life.

use rustls::{ClientConfig, NamedGroup, crypto::CryptoProvider};
use std::sync::{Arc, OnceLock};
use tokio_tungstenite026::Connector;
use tracing::error;

/// The ALPN protocols the REST client offers (see the module docs for why not `h2`).
const REST_ALPN: [&[u8]; 1] = [b"http/1.1"];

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
    /// (see the module docs), which is logged once. Either outcome holds for the process's life.
    ///
    /// On Linux the first call reads the system's CA certificates from disk, blocking the caller.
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

    /// `builder` HTTP/1.1 only, with the REST TLS of `tls`, or the SDK's default TLS for `None`.
    pub(super) fn apply_rest(
        tls: Option<&Self>,
        builder: reqwest012::ClientBuilder,
    ) -> reqwest012::ClientBuilder {
        // The SDK's default TLS would offer `h2` (it builds reqwest with `http2`); see the module
        // docs for why REST stays on HTTP/1.1.
        let builder = builder.http1_only();
        match tls {
            Some(tls) => builder.use_preconfigured_tls(tls.rest.clone()),
            None => builder,
        }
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

/// aws-lc-rs's default provider with `X25519MLKEM768` first among its key exchange groups and
/// `X25519` second, `SECP256R1` left out, and the others kept in rustls's default order.
///
/// To a server it has no record of, the client sends two key shares, and the order chooses both.
/// The first group's makes the exchange post-quantum against a server that supports it. The second
/// lets a server that does not answer without another round trip: up to rustls 0.23.48 it is the
/// hybrid's X25519 half, and from 0.23.49 it is the first classical group's. X25519 is that group
/// here because its share is then the hybrid's own half, at no cost, where rustls's default order
/// (SECP384R1 the first classical group, from 0.23.48) would generate another key. Once a TLS 1.3
/// server has chosen a group, later connections to it send that group's share alone (up to
/// 0.23.48, the hybrid's still with its X25519 half).
///
/// `SECP256R1` is left out rather than put last, because a server need not follow the client's
/// order (see the module docs).
///
/// rustls 0.23.48 and later already put `X25519MLKEM768` first by default. Moving it is kept for a
/// downstream build on an earlier 0.23 release without `prefer-post-quantum`, whose default puts it
/// last.
fn post_quantum_first() -> CryptoProvider {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider
        .kx_groups
        .retain(|group| group.name() != NamedGroup::secp256r1);
    // Stable, so the other groups keep their relative order.
    provider.kx_groups.sort_by_key(|group| match group.name() {
        NamedGroup::X25519MLKEM768 => 0,
        NamedGroup::X25519 => 1,
        _ => 2,
    });
    provider
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn the_hybrid_group_comes_first_then_x25519_and_p256_is_left_out() {
        let default = rustls::crypto::aws_lc_rs::default_provider();
        let names = |provider: &CryptoProvider| {
            provider
                .kx_groups
                .iter()
                .map(|group| group.name())
                .collect::<Vec<_>>()
        };

        let reordered = names(&post_quantum_first());

        assert_eq!(
            reordered[..2],
            [NamedGroup::X25519MLKEM768, NamedGroup::X25519]
        );
        // The locked rustls puts it first by default too, as the clients built on reqwest and
        // tokio-tungstenite rely on: a lock update that loses this fails here.
        assert_eq!(names(&default).first(), Some(&NamedGroup::X25519MLKEM768));
        let rest = names(&default)
            .into_iter()
            .filter(|name| {
                !matches!(
                    name,
                    NamedGroup::X25519MLKEM768 | NamedGroup::X25519 | NamedGroup::secp256r1
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(reordered[2..], rest);
    }

    /// What a ClientHello offers: the groups of its key shares, in order, all the groups it
    /// supports, in order, and its ALPN protocols.
    #[derive(Debug, PartialEq)]
    struct Offered {
        key_shares: Vec<u16>,
        groups: Vec<u16>,
        alpn: Vec<Vec<u8>>,
    }

    /// The groups the crate's TLS supports, as named on the wire, in its order: `X25519MLKEM768`,
    /// X25519 and P-384. P-256 (0x0017) is not among them.
    const GROUPS: [u16; 3] = [0x11ec, 0x001d, 0x0018];

    /// The SDK's REST settings for a test: `agent`'s, plus no proxy, so a proxy set in the test
    /// host's environment cannot take the connection away from the local listener.
    fn without_proxy(
        agent: binance_sdk::common::config::HttpAgent,
    ) -> binance_sdk::common::config::HttpAgent {
        binance_sdk::common::config::HttpAgent(Arc::new(move |builder| {
            (agent.0)(builder.no_proxy())
        }))
    }

    /// The ClientHello `client` sends to `listener`, read by [`capture_client_hello`]. Fails,
    /// rather than hangs, when the client and the capture have not both finished within ten
    /// seconds.
    async fn client_hello_of(
        listener: tokio::net::TcpListener,
        client: impl std::future::Future,
    ) -> Offered {
        let captured = tokio::spawn(capture_client_hello(listener));
        tokio::time::timeout(std::time::Duration::from_secs(10), async move {
            let _refused = client.await;
            captured.await
        })
        .await
        .expect("a connection to the local listener within 10s (a proxy in the environment?)")
        .unwrap()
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
        let (mut key_shares, mut groups, mut alpn) = (None, Vec::new(), Vec::new());
        while at < end {
            let (kind, len) = (u16_at(at), usize::from(u16_at(at + 2)));
            let data = at + 4;
            match kind {
                // key_share: the list's length, then entries of group, key length and key.
                0x0033 => {
                    let mut shares = Vec::new();
                    let mut entry = data + 2;
                    while entry < data + len {
                        shares.push(u16_at(entry));
                        entry += 4 + usize::from(u16_at(entry + 2));
                    }
                    key_shares = Some(shares);
                }
                // supported_groups: the list's length, then the groups.
                0x000a => {
                    groups = (data + 2..data + len).step_by(2).map(u16_at).collect();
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
            groups,
            alpn,
        }
    }

    /// What binance-sdk's own REST client, built with `agent`, sends first.
    async fn sdk_rest_client_hello(agent: binance_sdk::common::config::HttpAgent) -> Offered {
        use binance_sdk::{common::config::ConfigurationRestApi, spot::SpotRestApi};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let rest = SpotRestApi::from_config(
            ConfigurationRestApi::builder()
                .base_path(format!("https://127.0.0.1:{port}"))
                .agent(without_proxy(agent))
                .retries(0)
                .build()
                .unwrap(),
        );
        client_hello_of(listener, async move { rest.ping().await }).await
    }

    /// binance-sdk's own REST client, built through the crate's agent, opens with this crate's TLS:
    /// a post-quantum first key share, the crate's groups and `http/1.1`.
    #[tokio::test]
    async fn the_sdk_rest_client_offers_a_post_quantum_key_share_first() {
        let offered = sdk_rest_client_hello(crate::client::binance::shared::rest_agent(
            &Default::default(),
        ))
        .await;

        assert_eq!(
            offered,
            Offered {
                key_shares: KEY_SHARES.to_vec(),
                groups: GROUPS.to_vec(),
                alpn: vec![b"http/1.1".to_vec()],
            }
        );
    }

    /// Without the crate's TLS, the REST client keeps the SDK's default TLS, which would offer
    /// `h2` as well, and still offers only `http/1.1`.
    #[tokio::test]
    async fn without_the_crate_tls_the_sdk_rest_client_still_offers_only_http1() {
        let agent = binance_sdk::common::config::HttpAgent(Arc::new(|builder| {
            BinanceTls::apply_rest(None, builder)
        }));

        let offered = sdk_rest_client_hello(agent).await;

        assert!(!offered.groups.is_empty(), "a supported_groups extension");
        assert_eq!(offered.alpn, [b"http/1.1".to_vec()]);
    }

    /// Building a REST configuration leaves a process default rustls provider installed, as the
    /// `binance` module's docs tell applications. Nothing in this crate installs one itself, so
    /// this holds only while binance-sdk's TLS feature does: if a bump stops it, the docs (and the
    /// "No provider set" reasoning in the manifest) need revisiting.
    #[test]
    fn building_a_rest_configuration_installs_a_default_provider() {
        binance_sdk::common::config::ConfigurationRestApi::builder()
            .api_key("key")
            .api_secret("secret")
            .agent(crate::client::binance::shared::rest_agent(
                &Default::default(),
            ))
            .build()
            .unwrap();

        assert!(CryptoProvider::get_default().is_some());
    }

    /// binance-sdk's WebSocket, given the crate's connector, opens with this crate's TLS: a
    /// post-quantum first key share, the crate's groups and no ALPN.
    #[tokio::test]
    async fn the_sdk_websocket_offers_a_post_quantum_key_share_first() {
        use binance_sdk::common::{config::ConfigurationWebsocketApi, websocket::WebsocketApi};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let config = ConfigurationWebsocketApi::builder()
            .api_key("key")
            .api_secret("secret")
            .ws_url(format!("wss://127.0.0.1:{port}"))
            .agent(BinanceTls::ws_connector().expect("the test host has system CA certificates"))
            .build()
            .unwrap();

        let offered = client_hello_of(listener, async move {
            WebsocketApi::new(config, vec![]).connect().await
        })
        .await;

        assert_eq!(
            offered,
            Offered {
                key_shares: KEY_SHARES.to_vec(),
                groups: GROUPS.to_vec(),
                alpn: vec![],
            }
        );
    }

    #[test]
    fn rest_offers_only_http1_and_the_websocket_offers_no_alpn() {
        let tls = BinanceTls::get().expect("the test host has system CA certificates");

        assert_eq!(tls.rest.alpn_protocols, [b"http/1.1".to_vec()]);
        assert!(tls.ws.alpn_protocols.is_empty());
    }
}
