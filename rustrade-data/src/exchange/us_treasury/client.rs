//! The HTTP client for Treasury's daily par yield curve files.

use super::{
    ParYieldCurve, archive,
    error::{MESSAGE_BYTES, UsTreasuryError},
    manifest,
};
use crate::exchange::{
    http::{
        client_builder,
        file::{FileError, get_file},
        http_base_url, interval, truncate_str,
    },
    pacer::Pacer,
};
use jiff::{Timestamp, civil::Date};
use reqwest::StatusCode;
use rustrade_integration::error::message_with_causes;
use rustrade_integration::protocol::network::NetworkOptions;
use std::{num::NonZeroU32, ops::RangeInclusive, sync::Arc, time::Duration};

/// Where Treasury serves its website and rate files.
pub const DEFAULT_BASE_URL: &str = "https://home.treasury.gov";

/// The User-Agent the client sends. Treasury answers a request without one with a 404 page.
pub const USER_AGENT: &str = crate::exchange::http::file::USER_AGENT;

/// Where Treasury lists its published rate files.
const MANIFEST_PATH: &str = "/api/rates/manifest.json";

/// The client's default pace: one request a second. Treasury publishes no limit.
const DEFAULT_REQUESTS_PER_SECOND: NonZeroU32 = NonZeroU32::MIN;

/// The period the pace counts over.
const SECOND: Duration = Duration::from_secs(1);

/// How long one request may take in all, transfer included. The largest file is about 0.6 MB.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

/// The most the client reads of one answer, far above any file Treasury serves today.
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

/// A client for Treasury's daily par yield curve rates.
///
/// See the [module documentation](super) for what it returns and how.
///
/// # Request rate
/// Treasury publishes no request limit. This client spaces its requests evenly, one a second by
/// default ([`with_max_requests_per_second`](Self::with_max_requests_per_second)). Clones share
/// the pace; separate clients do not.
///
/// # Errors and retries
/// The client does not retry; see [`UsTreasuryError::is_transient`].
///
/// # Redirects
/// Redirects are not followed: a moved file is a change to how Treasury publishes the series, so
/// a 3xx answer fails the request with [`UsTreasuryError::Api`], whose message names where it
/// pointed.
#[derive(Clone)]
pub struct UsTreasuryClient {
    http: reqwest::Client,
    base_url: String,
    pacer: Arc<Pacer>,
}

impl UsTreasuryClient {
    /// A client for Treasury's own server, sending [`USER_AGENT`].
    ///
    /// # Errors
    /// [`UsTreasuryError::InvalidInput`] if the HTTP client cannot be built.
    pub fn new() -> Result<Self, UsTreasuryError> {
        let http = Self::build_http(&NetworkOptions::default())?;
        Ok(Self {
            http,
            base_url: DEFAULT_BASE_URL.to_owned(),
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
    /// [`UsTreasuryError::InvalidInput`] if the HTTP client cannot be built with them.
    pub fn with_network(self, network: NetworkOptions) -> Result<Self, UsTreasuryError> {
        Ok(Self {
            http: Self::build_http(&network)?,
            ..self
        })
    }

    /// The HTTP client every request goes through, making its connections as `network` says.
    fn build_http(network: &NetworkOptions) -> Result<reqwest::Client, UsTreasuryError> {
        client_builder(network)
            .user_agent(USER_AGENT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                UsTreasuryError::invalid_input(format!(
                    "building the HTTP client: {}",
                    message_with_causes(&e)
                ))
            })
    }

    /// The same client sending its requests to `base_url` in place of [`DEFAULT_BASE_URL`], such
    /// as a test server or a mirror.
    ///
    /// The URL must be `http` or `https`; a trailing `/` is ignored. Clones keep sharing the
    /// pace.
    pub fn with_base_url(self, base_url: &str) -> Result<Self, UsTreasuryError> {
        Ok(Self {
            base_url: http_base_url(base_url).map_err(UsTreasuryError::invalid_input)?,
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

    /// The par yield curve for every business day Treasury published in `dates` (both ends
    /// included), oldest first.
    ///
    /// Reads Treasury's list of published files, then each archive file the range needs: one
    /// request for the list plus one per file, at the client's pace. Treasury groups its history
    /// by decade up to 2019, then 2020–2023, then by year; a range within one of those is two
    /// requests, and the whole series from 1990 is eight. **Ask for a range once, never a day at
    /// a time:** each call reads the list and whole files again.
    ///
    /// Dates before 1990, when the series starts, and after the latest date Treasury has
    /// published have no curves. A day Treasury did not publish (a weekend, a holiday, a closure)
    /// has none either.
    ///
    /// # Errors
    /// - [`UsTreasuryError::InvalidInput`] if `dates` starts after it ends.
    /// - [`UsTreasuryError::ManifestChanged`] if the list of files cannot be read, or lacks a
    ///   file for a year the series should have.
    /// - [`UsTreasuryError::HeaderChanged`] or [`UsTreasuryError::Decode`] if a file does not
    ///   read; see the [module documentation](super#what-the-files-say).
    /// - [`UsTreasuryError::NotFound`], [`UsTreasuryError::UnexpectedContent`],
    ///   [`UsTreasuryError::TooLarge`], [`UsTreasuryError::Api`] or [`UsTreasuryError::Http`] for
    ///   an answer that is not the file.
    pub async fn par_yield_curve(
        &self,
        dates: RangeInclusive<Date>,
    ) -> Result<Vec<ParYieldCurve>, UsTreasuryError> {
        if dates.start() > dates.end() {
            return Err(UsTreasuryError::invalid_input(format!(
                "the range {} to {} starts after it ends",
                dates.start(),
                dates.end()
            )));
        }
        let (body, _) = self.get(MANIFEST_PATH, Fetch::Manifest).await?;
        let manifest = manifest::parse(&body)?;
        let mut curves = Vec::new();
        for cover in manifest::plan_cover(&manifest, &dates)? {
            let archive = cover.archive;
            let (body, observed_at) = self.get(&archive.path, Fetch::Archive).await?;
            let source = archive::Source {
                name: &archive.name,
                first_year: archive.first_year,
                last_year: archive.last_year,
            };
            curves.extend(archive::parse(
                source,
                &body,
                &dates,
                &cover.years,
                observed_at,
            )?);
        }
        // Each year comes from one file, but one file can serve years on both sides of a narrower
        // one (see `plan_cover`), so the files' rows taken in turn are not in date order.
        curves.sort_by_key(|curve| curve.date);
        Ok(curves)
    }

    /// The body of a successful `GET` of `path`, and when it was read.
    async fn get(&self, path: &str, fetch: Fetch) -> Result<(Vec<u8>, Timestamp), UsTreasuryError> {
        let url = format!("{}{path}", self.base_url);
        self.pacer.wait().await;
        let body = get_file(&self.http, &url, MAX_BODY_BYTES)
            .await
            .map_err(|e| match e {
                FileError::Transport(e) => UsTreasuryError::Http {
                    message: message_with_causes(&e),
                },
                FileError::Redirect { status, location } => UsTreasuryError::Api {
                    status,
                    message: format!(
                        "{url} redirects to {}",
                        truncate_str(location.as_deref().unwrap_or("nowhere"), MESSAGE_BYTES)
                    ),
                },
                FileError::Status { status, .. } if status == StatusCode::NOT_FOUND => {
                    match fetch {
                        Fetch::Manifest => {
                            UsTreasuryError::manifest(format!("{url} answered 404 Not Found"))
                        }
                        Fetch::Archive => UsTreasuryError::NotFound { url: url.clone() },
                    }
                }
                FileError::Status { status, body, .. } => UsTreasuryError::Api {
                    status: status.as_u16(),
                    message: truncate_str(&body, MESSAGE_BYTES),
                },
                FileError::Page { content_type } => UsTreasuryError::UnexpectedContent {
                    url: url.clone(),
                    content_type,
                },
                FileError::TooLarge => UsTreasuryError::TooLarge {
                    url: url.clone(),
                    limit: MAX_BODY_BYTES,
                },
            })?;
        Ok((body, Timestamp::now()))
    }
}

impl std::fmt::Debug for UsTreasuryClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UsTreasuryClient")
            .field("base_url", &self.base_url)
            .field("pacer", &self.pacer)
            .finish_non_exhaustive()
    }
}

/// Which file a request is for, which decides what a 404 means.
#[derive(Debug, Clone, Copy)]
enum Fetch {
    Manifest,
    Archive,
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
            let client = UsTreasuryClient::new()
                .unwrap()
                .with_base_url(&url)
                .unwrap()
                .with_network(from_loopback_2())
                .unwrap();
            let day = jiff::civil::date(2024, 1, 2);
            let _ = client.par_yield_curve(day..=day).await;
        })
        .await;

        assert_eq!(peer, LOOPBACK_2);
    }

    /// A refused connection's error says why, not only that sending the request failed.
    #[tokio::test]
    async fn a_refused_connection_keeps_its_cause_in_the_message() {
        let (_port, url, refusal) = crate::exchange::http::refused_test::refusing_server();
        let client = UsTreasuryClient::new()
            .unwrap()
            .with_base_url(&url)
            .unwrap();

        let error = {
            let day = jiff::civil::date(2024, 1, 2);
            client.par_yield_curve(day..=day).await.unwrap_err()
        };

        assert!(
            matches!(&error, UsTreasuryError::Http { message } if message.contains(&refusal)),
            "{error:?}"
        );
    }

    #[test]
    fn the_pace_is_one_request_a_second_unless_set() {
        let client = UsTreasuryClient::new().unwrap();
        assert_eq!(client.pacer.interval(), Duration::from_secs(1));
        let fast = client.with_max_requests_per_second(NonZeroU32::new(4).unwrap());
        assert_eq!(fast.pacer.interval(), Duration::from_millis(250));
    }

    #[test]
    fn a_base_url_must_be_http_and_loses_its_trailing_slash() {
        let client = UsTreasuryClient::new()
            .unwrap()
            .with_base_url("http://127.0.0.1:9/")
            .unwrap();
        assert_eq!(client.base_url, "http://127.0.0.1:9");
        assert!(matches!(
            UsTreasuryClient::new().unwrap().with_base_url("ftp://x"),
            Err(UsTreasuryError::InvalidInput { .. })
        ));
    }

    #[test]
    fn the_user_agent_names_this_crate_and_its_version() {
        assert_eq!(
            USER_AGENT,
            format!("rustrade-data/{}", env!("CARGO_PKG_VERSION"))
        );
    }
}
