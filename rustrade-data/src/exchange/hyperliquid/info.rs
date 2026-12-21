//! Requests to Hyperliquid's info endpoint, shared by the market metadata and the historical
//! candles.

use rustrade_instrument::hyperliquid::Network;
use rustrade_integration::protocol::network::NetworkOptions;
use serde::de::DeserializeOwned;
use std::time::Duration;

/// Hyperliquid's mainnet info endpoint.
const URL_MAINNET: &str = "https://api.hyperliquid.xyz/info";

/// Hyperliquid's testnet info endpoint.
const URL_TESTNET: &str = "https://api.hyperliquid-testnet.xyz/info";

/// The info endpoint of `network`.
pub(super) fn url(network: Network) -> &'static str {
    match network {
        Network::Mainnet => URL_MAINNET,
        Network::Testnet => URL_TESTNET,
    }
}

/// An HTTP client for the info endpoint that abandons each request after `timeout`, making its
/// connections as `network` says.
///
/// # Errors
/// If the client cannot be built with the options.
pub(super) fn client(
    timeout: Duration,
    network: &NetworkOptions,
) -> Result<reqwest::Client, reqwest::Error> {
    network
        .apply_to_reqwest(reqwest::Client::builder().timeout(timeout))
        .build()
}

/// Post `request` to the info endpoint at `url` and read the response as a `T`.
///
/// # Errors
/// If the request fails, the status is not a success, or the body is not a `T`.
pub(super) async fn post<T: DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
    request: &serde_json::Value,
) -> Result<T, reqwest::Error> {
    client
        .post(url)
        .json(request)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
}
