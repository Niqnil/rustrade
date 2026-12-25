//! The HTTP client for Cboe's index history and VX futures files.

use super::{
    CboeIndex, IndexDay, VxDay, VxExpiration,
    error::{CboeError, MESSAGE_BYTES},
    index, vx,
};
use crate::exchange::{
    http::{
        client_builder,
        file::{FileError, USER_AGENT, get_file, is_html},
        http_base_url, interval, truncate_str,
    },
    pacer::Pacer,
};
use jiff::{Timestamp, civil::Date};
use reqwest::StatusCode;
use rustrade_integration::error::message_with_causes;
use rustrade_integration::protocol::network::NetworkOptions;
use std::{num::NonZeroU32, sync::Arc, time::Duration};

/// Where Cboe serves index histories.
const INDEX_BASE_URL: &str = "https://cdn-api.cboe.com";
/// Where Cboe serves each VX contract's daily file.
const FUTURES_BASE_URL: &str = "https://cdn.cboe.com";
/// Where Cboe serves its final settlement prices.
const SETTLEMENT_BASE_URL: &str = "https://www-api.cboe.com";
/// Where Cboe serves its list of listed contracts.
const LISTING_BASE_URL: &str = "https://www.cboe.com";

const INDEX_PATH: &str = "/api/global/us_indices/daily_prices";
const VX_DAILY_PATH: &str = "/data/us/futures/market_statistics/historical_data/VX";
const FINAL_SETTLEMENTS_PATH: &str = "/us/futures/market_statistics/final_settlement_prices/csv/";
const LISTED_PATH: &str = "/us/futures/market_statistics/settlement/csv";

/// The client's default pace: one request a second. Cboe publishes no limit.
const DEFAULT_REQUESTS_PER_SECOND: NonZeroU32 = NonZeroU32::MIN;

/// The period the pace counts over.
const SECOND: Duration = Duration::from_secs(1);

/// How long one request may take in all, transfer included. The largest file, the VIX history,
/// is about 0.5 MB.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

/// The most the client reads of one answer, far above any file Cboe serves today.
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

/// The servers the client reads from.
#[derive(Debug, Clone)]
struct BaseUrls {
    index: String,
    futures: String,
    settlement: String,
    listing: String,
}

/// A client for Cboe's VIX-family index histories and VX futures files.
///
/// See the [module documentation](super) for what it returns, and for the terms the data comes
/// under.
///
/// # Request rate
/// Cboe publishes no request limit. This client spaces its requests evenly, one a second by
/// default ([`with_max_requests_per_second`](Self::with_max_requests_per_second)), across all of
/// Cboe's servers. Clones share the pace; separate clients do not.
///
/// # Errors and retries
/// The client does not retry; see [`CboeError::is_transient`].
///
/// # Redirects
/// Redirects are not followed: a moved file is a change to how Cboe publishes it, so a 3xx
/// answer fails the request with [`CboeError::Api`], whose message names where it pointed.
#[derive(Clone)]
pub struct CboeClient {
    http: reqwest::Client,
    base: BaseUrls,
    pacer: Arc<Pacer>,
}

impl CboeClient {
    /// A client for Cboe's own servers.
    ///
    /// # Errors
    /// [`CboeError::InvalidInput`] if the HTTP client cannot be built.
    pub fn new() -> Result<Self, CboeError> {
        let http = Self::build_http(&NetworkOptions::default())?;
        Ok(Self {
            http,
            base: BaseUrls {
                index: INDEX_BASE_URL.to_owned(),
                futures: FUTURES_BASE_URL.to_owned(),
                settlement: SETTLEMENT_BASE_URL.to_owned(),
                listing: LISTING_BASE_URL.to_owned(),
            },
            pacer: Arc::new(Pacer::new(interval(SECOND, DEFAULT_REQUESTS_PER_SECOND))),
        })
    }

    /// The same client making its connections as `network` says: from its local address, with
    /// its TLS configuration in place of the default (which verifies against the operating
    /// system's trust store), and bounded by its connect timeout in place of 10 s. Every request
    /// goes through the one HTTP client this replaces, so the options hold on all of them. It
    /// follows the environment's proxy variables, so with one set the server sees the proxy's
    /// address (see [`NetworkOptions`] § Proxies). The options replace any set before. Clones
    /// made before this call keep their own connections, and every clone keeps sharing the pace.
    ///
    /// # Errors
    /// [`CboeError::InvalidInput`] if the HTTP client cannot be built with them.
    pub fn with_network(self, network: NetworkOptions) -> Result<Self, CboeError> {
        Ok(Self {
            http: Self::build_http(&network)?,
            ..self
        })
    }

    /// The HTTP client every request goes through, making its connections as `network` says.
    fn build_http(network: &NetworkOptions) -> Result<reqwest::Client, CboeError> {
        client_builder(network)
            .user_agent(USER_AGENT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                CboeError::invalid_input(format!(
                    "building the HTTP client: {}",
                    message_with_causes(&e)
                ))
            })
    }

    /// The same client sending every request to `base_url`, such as a test server or a mirror,
    /// in place of Cboe's servers. The paths stay Cboe's, and no two files share one, so one
    /// server can serve them all.
    ///
    /// The URL must be `http` or `https`; a trailing `/` is ignored. Clones keep sharing the
    /// pace.
    ///
    /// # Errors
    /// [`CboeError::InvalidInput`] if `base_url` is not a valid `http` or `https` URL.
    pub fn with_base_url(self, base_url: &str) -> Result<Self, CboeError> {
        let base_url = http_base_url(base_url).map_err(CboeError::invalid_input)?;
        Ok(Self {
            base: BaseUrls {
                index: base_url.clone(),
                futures: base_url.clone(),
                settlement: base_url.clone(),
                listing: base_url,
            },
            ..self
        })
    }

    /// The same client sending at most `rate` requests a second. A fresh pace: clones made
    /// before this call keep sharing the old one.
    pub fn with_max_requests_per_second(self, rate: NonZeroU32) -> Self {
        Self {
            pacer: Arc::new(Pacer::new(interval(SECOND, rate))),
            ..self
        }
    }

    /// The whole published history of `index`, in file order (Cboe's files are oldest first).
    ///
    /// One request. Cboe serves each index's history as one file from its start (VIX from
    /// 1990), so there is no range to ask for: filter the result.
    ///
    /// # Errors
    /// - [`CboeError::NotFound`] if Cboe publishes no history for `index`.
    /// - [`CboeError::HeaderChanged`] or [`CboeError::Decode`] if the file does not read; see
    ///   [`IndexDay`].
    /// - [`CboeError::Blocked`], [`CboeError::UnexpectedContent`], [`CboeError::TooLarge`],
    ///   [`CboeError::Api`] or [`CboeError::Http`] for an answer that is not the file.
    pub async fn index_history(&self, index: &CboeIndex) -> Result<Vec<IndexDay>, CboeError> {
        let url = format!("{}{INDEX_PATH}/{index}_History.csv", self.base.index);
        let (body, observed_at) = self.get(&url).await?;
        index::parse_history(&url, index, &body, observed_at)
    }

    /// Every VX contract in Cboe's lists, expired and listed, monthly and weekly, sorted by
    /// expiry then symbol.
    ///
    /// Two requests: Cboe's final settlement prices (every contract expired since May 2013) and
    /// its list of listed contracts. A contract in both, one that settled since the listed file
    /// was made, is taken from the final settlements. The monthly contracts of January to April
    /// 2013 are in neither list, though their daily files exist.
    ///
    /// # Errors
    /// - [`CboeError::HeaderChanged`] or [`CboeError::Decode`] if a list does not read, or one
    ///   list gives a contract twice with different values.
    /// - [`CboeError::NotFound`], [`CboeError::Blocked`], [`CboeError::UnexpectedContent`],
    ///   [`CboeError::TooLarge`], [`CboeError::Api`] or [`CboeError::Http`] for an answer that
    ///   is not the list.
    pub async fn vx_expirations(&self) -> Result<Vec<VxExpiration>, CboeError> {
        let settled_url = format!("{}{FINAL_SETTLEMENTS_PATH}", self.base.settlement);
        let (body, _) = self.get(&settled_url).await?;
        let settled = vx::parse_final_settlements(&settled_url, &body)?;
        let listed_url = format!("{}{LISTED_PATH}", self.base.listing);
        let (body, _) = self.get(&listed_url).await?;
        let listed = vx::parse_listed(&listed_url, &body)?;
        vx::merge(&settled_url, &listed_url, settled, listed)
    }

    /// The daily rows of the VX contract expiring on `expiry`, monthly or weekly, in file order
    /// (oldest first).
    ///
    /// One request. Take `expiry` from [`vx_expirations`](Self::vx_expirations): a day that is
    /// no contract's expiry has no file. Cboe's files start with the contracts of 2013, and
    /// trail its settlement list by about a session.
    ///
    /// # Errors
    /// - [`CboeError::NotFound`] if no contract expiring on `expiry` has a file (or not yet).
    /// - [`CboeError::HeaderChanged`] or [`CboeError::Decode`] if the file does not read; see
    ///   [`VxDay`].
    /// - [`CboeError::Blocked`], [`CboeError::UnexpectedContent`], [`CboeError::TooLarge`],
    ///   [`CboeError::Api`] or [`CboeError::Http`] for an answer that is not the file.
    pub async fn vx_daily(&self, expiry: Date) -> Result<Vec<VxDay>, CboeError> {
        let url = format!("{}{VX_DAILY_PATH}/VX_{expiry}.csv", self.base.futures);
        let (body, observed_at) = self.get(&url).await?;
        vx::parse_daily(&url, expiry, &body, observed_at)
    }

    /// The body of a successful `GET` of `url`, and when it was read.
    async fn get(&self, url: &str) -> Result<(Vec<u8>, Timestamp), CboeError> {
        self.pacer.wait().await;
        let body = get_file(&self.http, url, MAX_BODY_BYTES)
            .await
            .map_err(|e| file_error(url, e))?;
        Ok((body, Timestamp::now()))
    }
}

impl std::fmt::Debug for CboeClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CboeClient")
            .field("base", &self.base)
            .field("pacer", &self.pacer)
            .finish_non_exhaustive()
    }
}

/// What a failed `GET` of `url` means at Cboe.
///
/// Cboe's file servers (Amazon S3 behind a CDN) answer a file they do not have with 403 and an
/// XML `AccessDenied` body, not 404; its website answers a refused client with a 403 page.
fn file_error(url: &str, error: FileError) -> CboeError {
    match error {
        FileError::Transport(e) => CboeError::Http {
            message: message_with_causes(&e),
        },
        FileError::Redirect { status, location } => CboeError::Api {
            status,
            message: format!(
                "{url} redirects to {}",
                truncate_str(location.as_deref().unwrap_or("nowhere"), MESSAGE_BYTES)
            ),
        },
        FileError::Status { status, .. } if status == StatusCode::NOT_FOUND => {
            CboeError::NotFound {
                url: url.to_owned(),
            }
        }
        FileError::Status {
            status,
            content_type,
            body,
        } if status == StatusCode::FORBIDDEN => {
            if is_xml(&content_type) && body.contains("<Code>AccessDenied</Code>") {
                CboeError::NotFound {
                    url: url.to_owned(),
                }
            } else if is_html(&content_type) {
                CboeError::Blocked {
                    url: url.to_owned(),
                }
            } else {
                CboeError::Api {
                    status: status.as_u16(),
                    message: truncate_str(&body, MESSAGE_BYTES),
                }
            }
        }
        FileError::Status { status, body, .. } => CboeError::Api {
            status: status.as_u16(),
            message: truncate_str(&body, MESSAGE_BYTES),
        },
        FileError::Page { content_type } => CboeError::UnexpectedContent {
            url: url.to_owned(),
            content_type,
        },
        FileError::TooLarge => CboeError::TooLarge {
            url: url.to_owned(),
            limit: MAX_BODY_BYTES,
        },
    }
}

fn is_xml(content_type: &str) -> bool {
    let media_type = content_type.split(';').next().unwrap_or_default().trim();
    media_type.eq_ignore_ascii_case("application/xml")
        || media_type.eq_ignore_ascii_case("text/xml")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    /// The options reach the client every request goes through, and setting them keeps the base
    /// URL set before.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn requests_connect_from_the_network_options_local_address() {
        use crate::exchange::http::network_test::{LOOPBACK_2, from_loopback_2, peer_of};

        let peer = peer_of(|url| async move {
            let client = CboeClient::new()
                .unwrap()
                .with_base_url(&url)
                .unwrap()
                .with_network(from_loopback_2())
                .unwrap();
            let _ = client.index_history(&CboeIndex::VIX).await;
        })
        .await;

        assert_eq!(peer, LOOPBACK_2);
    }

    /// A refused connection's error says why, not only that sending the request failed.
    #[tokio::test]
    async fn a_refused_connection_keeps_its_cause_in_the_message() {
        let (_port, url, refusal) = crate::exchange::http::refused_test::refusing_server();
        let client = CboeClient::new().unwrap().with_base_url(&url).unwrap();

        let error = client.index_history(&CboeIndex::VIX).await.unwrap_err();

        assert!(
            matches!(&error, CboeError::Http { message } if message.contains(&refusal)),
            "{error:?}"
        );
    }

    #[test]
    fn the_pace_is_one_request_a_second_unless_set() {
        let client = CboeClient::new().unwrap();
        assert_eq!(client.pacer.interval(), Duration::from_secs(1));
        let fast = client.with_max_requests_per_second(NonZeroU32::new(4).unwrap());
        assert_eq!(fast.pacer.interval(), Duration::from_millis(250));
    }

    #[test]
    fn the_default_servers_are_cboes_and_a_base_url_replaces_them_all() {
        let client = CboeClient::new().unwrap();
        assert_eq!(client.base.index, "https://cdn-api.cboe.com");
        assert_eq!(client.base.futures, "https://cdn.cboe.com");
        assert_eq!(client.base.settlement, "https://www-api.cboe.com");
        assert_eq!(client.base.listing, "https://www.cboe.com");
        let mirror = client.with_base_url("http://127.0.0.1:9/").unwrap();
        for base in [
            &mirror.base.index,
            &mirror.base.futures,
            &mirror.base.settlement,
            &mirror.base.listing,
        ] {
            assert_eq!(base, "http://127.0.0.1:9");
        }
        assert!(matches!(
            CboeClient::new().unwrap().with_base_url("ftp://x"),
            Err(CboeError::InvalidInput { .. })
        ));
    }

    #[test]
    fn the_user_agent_names_this_crate_and_its_version() {
        assert_eq!(
            USER_AGENT,
            format!("rustrade-data/{}", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn xml_is_told_apart_by_its_content_type() {
        assert!(is_xml("application/xml"));
        assert!(is_xml("text/xml; charset=utf-8"));
        assert!(is_xml("APPLICATION/XML"));
        assert!(!is_xml("text/html"));
        assert!(!is_xml("application/xhtml+xml"));
        assert!(!is_xml(""));
    }
}
