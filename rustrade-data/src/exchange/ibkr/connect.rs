//! How the market data stream and the historical client open their connection to TWS/Gateway.

use crate::error::DataError;
use ibapi::client::blocking::ClientBuilder;
use rustrade_integration::protocol::network::{
    NetworkOption, NetworkOptions, UnsupportedNetworkOption,
};

/// Refuse the options the connection to TWS/Gateway cannot apply: it is plain TCP, so TLS.
pub(super) fn ensure_supported(network: &NetworkOptions) -> Result<(), UnsupportedNetworkOption> {
    network.ensure_supported(
        &[NetworkOption::LocalAddress, NetworkOption::ConnectTimeout],
        "IBKR TWS/Gateway connection",
    )
}

/// `builder` connecting to `url` (`host:port`) as `network` says.
///
/// With no network option set, `ibapi` dials the address itself. Otherwise it is given a connector
/// that dials through the options, which it runs again at every reconnect.
///
/// # Errors
/// [`DataError::Socket`] if an option is set and `url` is not `host:port`.
pub(super) fn dial(
    builder: ClientBuilder,
    url: &str,
    network: &NetworkOptions,
) -> Result<ClientBuilder, DataError> {
    if network.set_options().next().is_none() {
        return Ok(builder.address(url));
    }
    let (host, port) = url
        .rsplit_once(':')
        .and_then(|(host, port)| Some((host.to_owned(), port.parse::<u16>().ok()?)))
        .ok_or_else(|| DataError::Socket(format!("IB connect: {url:?} is not host:port")))?;
    let network = network.clone();
    Ok(builder.connector(move || network.connect_tcp_blocking(&host, port)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: a panic is the failure report
mod tests {
    use super::super::{
        IbkrStreamConfig, IbkrSubscription, historical::IbkrHistoricalData,
        historical::IbkrHistoricalDataConfig,
    };
    use super::*;
    use crate::{exchange::ibkr::IbkrMarketStream, streams::consumer::MarketStreamOptions};
    use rustrade_instrument::{ibkr::ContractsByName, instrument::name::InstrumentNameExchange};
    use std::{
        net::{IpAddr, Ipv4Addr, TcpListener},
        sync::Arc,
        thread,
        time::{Duration, Instant},
    };

    const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

    /// A stand-in gateway that accepts one connection, notes where it came from, and hangs up
    /// without speaking the IB protocol, so the connect that made it fails at the handshake.
    fn hang_up_on_one_connection() -> (u16, thread::JoinHandle<IpAddr>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        // Gives up after a deadline, so a connect that never arrives fails the test.
        let peer = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match listener.accept() {
                    Ok((_, peer)) => return peer.ip(),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "nothing connected");
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("{error}"),
                }
            }
        });
        (port, peer)
    }

    fn tls() -> NetworkOptions {
        NetworkOptions::default().with_tls(Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth(),
        ))
    }

    fn from_local() -> NetworkOptions {
        NetworkOptions::default()
            .with_local_address(LOCAL)
            .with_connect_timeout(Duration::from_secs(5))
    }

    #[test]
    fn both_configs_refuse_tls_and_accept_the_rest() {
        let refusal =
            "IBKR TWS/Gateway connection cannot apply the TLS configuration network option";
        let stream = IbkrStreamConfig::default();
        let historical = IbkrHistoricalDataConfig::default();

        let refused = stream.clone().with_network(tls()).unwrap_err();
        assert_eq!(refused.to_string(), refusal);
        let refused = historical.clone().with_network(tls()).unwrap_err();
        assert_eq!(refused.to_string(), refusal);

        let stream = stream.with_network(from_local()).unwrap();
        assert_eq!(stream.network().local_address(), Some(LOCAL));
        // Setting the request timeout after the options keeps them.
        let historical = historical
            .with_network(from_local())
            .unwrap()
            .with_request_timeout(None);
        assert_eq!(historical.network().local_address(), Some(LOCAL));
        assert_eq!(historical.request_timeout, None);
    }

    #[test]
    fn the_network_options_are_not_part_of_the_serialised_stream_config() {
        let config = IbkrStreamConfig::default()
            .with_network(from_local())
            .unwrap();

        let json = serde_json::to_string(&config).unwrap();
        let back: IbkrStreamConfig = serde_json::from_str(&json).unwrap();

        assert!(!json.contains("127.0.0.2"), "{json}");
        assert_eq!(back.network().set_options().count(), 0);
    }

    /// 127.0.0.2 is an address Linux routes to the loopback interface.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_historical_client_connects_from_the_configured_local_address() {
        let (port, peer) = hang_up_on_one_connection();
        let config = IbkrHistoricalDataConfig::default()
            .with_network(from_local())
            .unwrap();

        let result = IbkrHistoricalData::connect_with(&format!("127.0.0.1:{port}"), 1, config);

        assert!(result.is_err(), "a stand-in that hangs up connected");
        assert_eq!(peer.join().unwrap(), LOCAL);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn the_stream_connects_from_the_configured_local_address() {
        let (port, peer) = hang_up_on_one_connection();
        let config = IbkrStreamConfig::new("127.0.0.1", port, 1)
            .with_network(from_local())
            .unwrap();

        let result = IbkrMarketStream::init(
            config,
            ContractsByName::new(),
            vec![IbkrSubscription::quotes(
                (),
                InstrumentNameExchange::new("SPY"),
            )],
            MarketStreamOptions::default(),
        )
        .await;

        assert!(result.is_err(), "a stand-in that hangs up connected");
        assert_eq!(peer.join().unwrap(), LOCAL);
    }

    #[test]
    fn a_url_without_a_port_is_refused_when_an_option_is_set() {
        for url in ["127.0.0.1", "127.0.0.1:gateway", "127.0.0.1:70000"] {
            let config = IbkrHistoricalDataConfig::default()
                .with_network(from_local())
                .unwrap();

            let error = IbkrHistoricalData::connect_with(url, 1, config).unwrap_err();

            assert_eq!(
                error,
                DataError::Socket(format!("IB connect: {url:?} is not host:port"))
            );
        }
    }
}
