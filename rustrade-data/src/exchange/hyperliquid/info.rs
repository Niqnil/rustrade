//! Requests to Hyperliquid's info endpoint, shared by the market metadata and the historical
//! candles.

use crate::exchange::http::{MAX_ERROR_BODY_DOWNLOAD_BYTES, read_body_capped, truncate_str};
use rustrade_instrument::hyperliquid::Network;
use rustrade_integration::protocol::network::NetworkOptions;
use serde::de::DeserializeOwned;
use std::time::Duration;

/// Hyperliquid's mainnet info endpoint.
const URL_MAINNET: &str = "https://api.hyperliquid.xyz/info";

/// Hyperliquid's testnet info endpoint.
const URL_TESTNET: &str = "https://api.hyperliquid-testnet.xyz/info";

/// The longest part of a refusal's body an [`InfoError::Refused`] keeps.
const REFUSAL_BODY_MAX_BYTES: usize = 512;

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

/// Why an info request failed.
#[derive(Debug, thiserror::Error)]
pub(super) enum InfoError {
    /// The request failed or timed out, or the response could not be read. The message is
    /// reqwest's, which leaves out the cause: read it from the error's sources.
    #[error(transparent)]
    Http(#[from] reqwest::Error),

    /// Hyperliquid answered with a status other than success. `body` is the start of what it
    /// sent, which says why.
    #[error("HTTP {status}: {body}")]
    Refused { status: u16, body: String },

    /// The response is not the expected one. The message leaves out why, which is the source.
    #[error("unexpected response")]
    Decode(#[from] serde_json::Error),
}

/// Post `request` to the info endpoint at `url` and read the response as a `T`.
///
/// # Errors
/// [`InfoError::Http`] if the request fails, [`InfoError::Refused`] for a status other than
/// success, and [`InfoError::Decode`] if the body is not a `T`.
pub(super) async fn post<T: DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
    request: &serde_json::Value,
) -> Result<T, InfoError> {
    let response = client.post(url).json(request).send().await?;
    let status = response.status();
    if !status.is_success() {
        let body = read_body_capped(response, MAX_ERROR_BODY_DOWNLOAD_BYTES).await?;
        return Err(InfoError::Refused {
            status: status.as_u16(),
            body: truncate_str(&body, REFUSAL_BODY_MAX_BYTES),
        });
    }
    Ok(serde_json::from_slice(&response.bytes().await?)?)
}
