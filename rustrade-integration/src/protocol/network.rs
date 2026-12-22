mod blocking;

use rustls::ClientConfig;
use std::{
    fmt::{self, Debug, Display},
    net::IpAddr,
    sync::Arc,
    time::Duration,
};

/// How a client makes its network connections: the local address to connect from, the TLS
/// configuration, and the bound on establishing a connection.
///
/// One value serves every connection a client opens, REST and WebSocket alike, so a setting
/// reaches all of them or the client refuses it: a client that cannot apply a set option to one
/// of its connections fails when it is built, with an [`UnsupportedNetworkOption`] naming the
/// option and the connection, rather than connecting without it. Each client's rustdoc says which
/// options it applies.
///
/// [`NetworkOptions::default`] sets nothing: each connection keeps its client's own defaults (the
/// operating system's trust store, the operating system's choice of local address, the client's
/// connect timeout).
///
/// # Proxies
/// There is no proxy option. REST clients follow the `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and
/// `NO_PROXY` environment variables, as reqwest does by default; WebSocket connections do not, and
/// connect directly. A proxy sits between a REST client and the venue, so the venue then sees the
/// proxy's address, and a local address applies to the connection to the proxy; a caller who needs
/// the venue to see the local address unsets the proxy variables (or lists the venue in
/// `NO_PROXY`). A WebSocket connects from the local address either way.
#[derive(Clone, Default)]
pub struct NetworkOptions {
    local_address: Option<IpAddr>,
    tls: Option<Arc<ClientConfig>>,
    connect_timeout: Option<Duration>,
}

impl NetworkOptions {
    /// Connect from `address`, for a venue that accepts an API key only from listed addresses.
    ///
    /// Only destinations of `address`'s family are tried: an IPv4 address connects only to a
    /// host's IPv4 addresses, an IPv6 one only to its IPv6 addresses. The unspecified address
    /// (`0.0.0.0` or `::`) picks the family and leaves the operating system to choose the local
    /// address. A connection to a host with no address of that family fails.
    #[must_use]
    pub fn with_local_address(mut self, address: IpAddr) -> Self {
        self.local_address = Some(address);
        self
    }

    /// Use `config` for TLS, in place of the operating system's trust store (another root store,
    /// a client certificate).
    ///
    /// Every connection speaks HTTP/1.1: a WebSocket upgrades it, and this crate builds reqwest
    /// without its `http2` feature, so a REST server that chose `h2` would fail the request. A
    /// connection therefore offers only `http/1.1` over ALPN when the configuration lists any
    /// protocol, and none when it lists none. The configuration itself is not changed.
    #[must_use]
    pub fn with_tls(mut self, config: Arc<ClientConfig>) -> Self {
        self.tls = Some(config);
        self
    }

    /// Bound establishing a connection by `timeout`.
    ///
    /// For a WebSocket that is the whole connection: resolving the host, the TCP connect, the TLS
    /// handshake and the HTTP upgrade. For a REST client it is the TCP connect and the TLS
    /// handshake of each new connection; each request also keeps its client's own request timeout.
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// The local address connections are made from, if set.
    pub fn local_address(&self) -> Option<IpAddr> {
        self.local_address
    }

    /// The caller's TLS configuration, if set.
    pub fn tls(&self) -> Option<&Arc<ClientConfig>> {
        self.tls.as_ref()
    }

    /// The bound on establishing a connection, if set.
    pub fn connect_timeout(&self) -> Option<Duration> {
        self.connect_timeout
    }

    /// The TLS configuration for a connection that speaks only HTTP/1.1, if one is set: the
    /// caller's, offering only `http/1.1` over ALPN when it lists any protocol (see
    /// [`with_tls`](Self::with_tls)). For a client whose HTTP stack takes the configuration
    /// itself, rather than through [`apply_to_reqwest`](Self::apply_to_reqwest) or
    /// [`connect_with`](crate::protocol::websocket::connect_with).
    pub fn http1_tls(&self) -> Option<Arc<ClientConfig>> {
        self.tls.as_ref().map(http1_tls)
    }

    /// The options that are set.
    pub fn set_options(&self) -> impl Iterator<Item = NetworkOption> + '_ {
        [
            (self.local_address.is_some(), NetworkOption::LocalAddress),
            (self.tls.is_some(), NetworkOption::Tls),
            (
                self.connect_timeout.is_some(),
                NetworkOption::ConnectTimeout,
            ),
        ]
        .into_iter()
        .filter_map(|(set, option)| set.then_some(option))
    }

    /// Refuse the options that are set but not in `supported`, for a `connection` that cannot
    /// apply them.
    ///
    /// For a client to call when it is built, so a setting it would otherwise drop fails at once.
    ///
    /// # Errors
    /// [`UnsupportedNetworkOption`] for the first set option missing from `supported`.
    pub fn ensure_supported(
        &self,
        supported: &[NetworkOption],
        connection: &'static str,
    ) -> Result<(), UnsupportedNetworkOption> {
        match self
            .set_options()
            .find(|option| !supported.contains(option))
        {
            Some(option) => Err(UnsupportedNetworkOption { option, connection }),
            None => Ok(()),
        }
    }

    /// Apply the set options to a reqwest `builder`: the local address, the TLS configuration
    /// (offering only `http/1.1` over ALPN, see [`with_tls`](Self::with_tls)) and the connect
    /// timeout. An option that is not set leaves the
    /// builder's own setting.
    ///
    /// A TLS configuration replaces the builder's TLS backend, so reqwest's own TLS settings
    /// (`add_root_certificate`, `danger_accept_invalid_certs`, `tls_sni`, `min_tls_version`, ...)
    /// have no effect on the client: set them in the `ClientConfig`. A `rustls` version that
    /// reqwest does not share with this crate is reported by `ClientBuilder::build`, not by this
    /// method.
    pub fn apply_to_reqwest(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        let mut builder = builder;
        if let Some(address) = self.local_address {
            builder = builder.local_address(address);
        }
        if let Some(config) = &self.tls {
            builder = builder.tls_backend_preconfigured(ClientConfig::clone(&http1_tls(config)));
        }
        if let Some(timeout) = self.connect_timeout {
            builder = builder.connect_timeout(timeout);
        }
        builder
    }
}

/// HTTP/1.1's ALPN protocol name.
const HTTP_1_1: &[u8] = b"http/1.1";

/// `config` as a connection that speaks only HTTP/1.1 uses it: offering only `http/1.1` over ALPN
/// when it lists any protocol (the same `Arc` when it already does, or lists none).
pub(crate) fn http1_tls(config: &Arc<ClientConfig>) -> Arc<ClientConfig> {
    if config.alpn_protocols.is_empty() || config.alpn_protocols == [HTTP_1_1] {
        return Arc::clone(config);
    }
    let mut config = ClientConfig::clone(config);
    config.alpn_protocols = vec![HTTP_1_1.to_vec()];
    Arc::new(config)
}

impl Debug for NetworkOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // A `ClientConfig`'s own `Debug` lists its whole state: say only whether one is set.
        let tls = if self.tls.is_some() {
            "caller's configuration"
        } else {
            "default"
        };
        f.debug_struct("NetworkOptions")
            .field("local_address", &self.local_address)
            .field("tls", &tls)
            .field("connect_timeout", &self.connect_timeout)
            .finish()
    }
}

/// One of the settings of [`NetworkOptions`].
///
/// `#[non_exhaustive]`: options may be added without a major-version bump.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[non_exhaustive]
pub enum NetworkOption {
    /// [`NetworkOptions::with_local_address`].
    LocalAddress,
    /// [`NetworkOptions::with_tls`].
    Tls,
    /// [`NetworkOptions::with_connect_timeout`].
    ConnectTimeout,
}

impl Display for NetworkOption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::LocalAddress => "local address",
            Self::Tls => "TLS configuration",
            Self::ConnectTimeout => "connect timeout",
        })
    }
}

/// A [`NetworkOption`] was set for a connection that cannot apply it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{connection} cannot apply the {option} network option")]
#[non_exhaustive]
pub struct UnsupportedNetworkOption {
    /// The option that was set.
    pub option: NetworkOption,
    /// The connection that cannot apply it, as the client names it.
    pub connection: &'static str,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: a panic is the failure report
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::{io::AsyncReadExt, net::TcpListener};

    fn test_tls(alpn: &[&[u8]]) -> Arc<ClientConfig> {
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

    fn all_set() -> NetworkOptions {
        NetworkOptions::default()
            .with_local_address(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .with_tls(test_tls(&[]))
            .with_connect_timeout(Duration::from_secs(3))
    }

    #[test]
    fn the_default_sets_nothing() {
        let options = NetworkOptions::default();

        assert_eq!(options.set_options().count(), 0);
        assert_eq!(options.local_address(), None);
        assert!(options.tls().is_none());
        assert_eq!(options.connect_timeout(), None);
        assert_eq!(
            format!("{options:?}"),
            "NetworkOptions { local_address: None, tls: \"default\", connect_timeout: None }"
        );
        assert_eq!(options.ensure_supported(&[], "test connection"), Ok(()));
    }

    #[test]
    fn each_setter_sets_its_option() {
        let options = all_set();

        assert_eq!(
            options.set_options().collect::<Vec<_>>(),
            [
                NetworkOption::LocalAddress,
                NetworkOption::Tls,
                NetworkOption::ConnectTimeout
            ]
        );
        assert_eq!(
            options.local_address(),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST))
        );
        assert!(options.tls().is_some());
        assert_eq!(options.connect_timeout(), Some(Duration::from_secs(3)));
        assert_eq!(
            format!("{options:?}"),
            "NetworkOptions { local_address: Some(127.0.0.1), tls: \"caller's configuration\", \
             connect_timeout: Some(3s) }"
        );
    }

    #[test]
    fn an_option_set_but_not_supported_is_refused() {
        let options = all_set();
        let all = [
            NetworkOption::LocalAddress,
            NetworkOption::Tls,
            NetworkOption::ConnectTimeout,
        ];

        assert_eq!(options.ensure_supported(&all, "test connection"), Ok(()));
        for refused in all {
            let supported: Vec<_> = all.into_iter().filter(|o| *o != refused).collect();
            let error = options
                .ensure_supported(&supported, "test connection")
                .unwrap_err();
            assert_eq!(
                error,
                UnsupportedNetworkOption {
                    option: refused,
                    connection: "test connection"
                }
            );
        }
        // The first set option the connection cannot apply is the one named.
        assert_eq!(
            options
                .ensure_supported(&[], "test connection")
                .unwrap_err()
                .option,
            NetworkOption::LocalAddress
        );
        assert_eq!(
            options
                .ensure_supported(&[NetworkOption::LocalAddress], "test connection")
                .unwrap_err()
                .option,
            NetworkOption::Tls
        );
        // An option that is not set is never refused.
        assert_eq!(
            NetworkOptions::default()
                .with_connect_timeout(Duration::from_secs(1))
                .ensure_supported(&[NetworkOption::ConnectTimeout], "test connection"),
            Ok(())
        );
        assert_eq!(
            UnsupportedNetworkOption {
                option: NetworkOption::Tls,
                connection: "Example WebSocket"
            }
            .to_string(),
            "Example WebSocket cannot apply the TLS configuration network option"
        );
    }

    #[test]
    fn the_options_reach_a_reqwest_builder() {
        let builder = all_set().apply_to_reqwest(reqwest::Client::builder());
        let debug = format!("{builder:?}");

        assert!(debug.contains("connect_timeout: 3s"), "{debug}");
        assert!(debug.contains("local_address: 127.0.0.1"), "{debug}");

        let untouched = format!(
            "{:?}",
            NetworkOptions::default().apply_to_reqwest(reqwest::Client::builder())
        );
        assert!(!untouched.contains("connect_timeout"), "{untouched}");
        assert!(!untouched.contains("local_address"), "{untouched}");
    }

    #[test]
    fn the_http1_tls_of_the_options_is_the_callers_narrowed() {
        assert!(NetworkOptions::default().http1_tls().is_none());

        let both = test_tls(&[b"h2", b"http/1.1"]);
        let options = NetworkOptions::default().with_tls(both.clone());

        assert_eq!(
            options.http1_tls().unwrap().alpn_protocols,
            [b"http/1.1".to_vec()]
        );
        assert_eq!(both.alpn_protocols.len(), 2, "the caller's config changed");
    }

    #[test]
    fn a_connection_offers_only_http_1_1_over_alpn() {
        for kept in [test_tls(&[]), test_tls(&[b"http/1.1"])] {
            assert!(Arc::ptr_eq(&http1_tls(&kept), &kept));
        }

        let both = test_tls(&[b"h2", b"http/1.1"]);
        let narrowed = http1_tls(&both);

        assert_eq!(narrowed.alpn_protocols, [b"http/1.1".to_vec()]);
        assert_eq!(both.alpn_protocols.len(), 2, "the caller's config changed");
    }

    #[tokio::test]
    async fn a_reqwest_client_makes_the_callers_tls_handshake() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let recorder = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut hello = vec![0_u8; 4096];
            let read = stream.read(&mut hello).await.unwrap();
            hello.truncate(read);
            hello
        });
        let client = NetworkOptions::default()
            .with_tls(test_tls(&[b"h2", b"http/1.1"]))
            .apply_to_reqwest(reqwest::Client::builder().no_proxy())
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
        assert_eq!(hello.first(), Some(&0x16), "not a TLS handshake record");
        // The ALPN extension (type 0x0010) holding exactly one name, `http/1.1`: no `h2`.
        let mut alpn = vec![0x00, 0x10, 0x00, 0x0b, 0x00, 0x09, 0x08];
        alpn.extend_from_slice(b"http/1.1");
        assert!(
            hello.windows(alpn.len()).any(|window| window == alpn),
            "the ALPN extension is not exactly [http/1.1]: {hello:02x?}"
        );
    }

    /// Linux routes all of 127.0.0.0/8 to the loopback, so a client can bind 127.0.0.2.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_reqwest_client_connects_from_the_local_address() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = tokio::spawn(async move { listener.accept().await.unwrap().1 });
        let local = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
        let client = NetworkOptions::default()
            .with_local_address(local)
            .apply_to_reqwest(reqwest::Client::builder().no_proxy())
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
        assert_eq!(peer.ip(), local);
    }
}
