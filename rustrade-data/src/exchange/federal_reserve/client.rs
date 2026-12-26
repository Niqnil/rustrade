//! The HTTP client for the Board's FOMC calendar and press release pages.

use super::{
    FomcMeeting, StatementLink, StatementRelease,
    error::{FederalReserveError, MESSAGE_BYTES},
    meetings, release,
};
use crate::exchange::{
    http::{
        client_builder,
        file::{FileError, get_page},
        http_base_url, interval, truncate_str,
    },
    pacer::Pacer,
};
use reqwest::StatusCode;
use rustrade_integration::error::message_with_causes;
use rustrade_integration::protocol::network::NetworkOptions;
use std::{num::NonZeroU32, ops::RangeInclusive, sync::Arc, time::Duration};

/// Where the Board serves its website.
pub const DEFAULT_BASE_URL: &str = "https://www.federalreserve.gov";

/// The User-Agent the client sends: this crate and its version.
pub const USER_AGENT: &str = crate::exchange::http::file::USER_AGENT;

/// The current calendar: the meetings of recent years and the next.
const CALENDAR_PATH: &str = "/monetarypolicy/fomccalendars.htm";

/// The client's default pace: one request a second. The Board publishes no limit.
const DEFAULT_REQUESTS_PER_SECOND: NonZeroU32 = NonZeroU32::MIN;

/// The period the pace counts over.
const SECOND: Duration = Duration::from_secs(1);

/// How long one request may take in all, transfer included. The largest page is about 0.2 MB.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// The most the client reads of one page, far above any the Board serves today.
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

/// A client for the FOMC's meeting calendar and its statements' press releases.
///
/// See the [module documentation](super) for what it returns and how.
///
/// # Request rate
/// The Board publishes no request limit. This client spaces its requests evenly, one a second
/// by default ([`with_max_requests_per_second`](Self::with_max_requests_per_second)). Clones
/// share the pace; separate clients do not.
///
/// # Errors and retries
/// The client does not retry; see [`FederalReserveError::is_transient`].
///
/// # Redirects
/// Redirects are not followed: a moved page is a change to how the Board publishes, so a 3xx
/// answer fails the request with [`FederalReserveError::Api`], whose message names where it
/// pointed.
#[derive(Clone)]
pub struct FederalReserveClient {
    http: reqwest::Client,
    base_url: String,
    pacer: Arc<Pacer>,
}

impl FederalReserveClient {
    /// A client for the Board's own server, sending [`USER_AGENT`].
    ///
    /// # Errors
    /// [`FederalReserveError::InvalidInput`] if the HTTP client cannot be built.
    pub fn new() -> Result<Self, FederalReserveError> {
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
    /// [`FederalReserveError::InvalidInput`] if the HTTP client cannot be built with them.
    pub fn with_network(self, network: NetworkOptions) -> Result<Self, FederalReserveError> {
        Ok(Self {
            http: Self::build_http(&network)?,
            ..self
        })
    }

    /// The HTTP client every request goes through, making its connections as `network` says.
    fn build_http(network: &NetworkOptions) -> Result<reqwest::Client, FederalReserveError> {
        client_builder(network)
            .user_agent(USER_AGENT)
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                FederalReserveError::invalid_input(format!(
                    "building the HTTP client: {}",
                    message_with_causes(&e)
                ))
            })
    }

    /// The same client sending its requests to `base_url` in place of [`DEFAULT_BASE_URL`], such
    /// as a test server or a mirror. A trailing `/` is ignored. Clones keep sharing the pace.
    ///
    /// # Errors
    /// [`FederalReserveError::InvalidInput`] unless the URL is `http` or `https`.
    pub fn with_base_url(self, base_url: &str) -> Result<Self, FederalReserveError> {
        Ok(Self {
            base_url: http_base_url(base_url).map_err(FederalReserveError::invalid_input)?,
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

    /// The FOMC's meetings in `years` (both ends included), in date order.
    ///
    /// Reads the current calendar, which lists recent years and the next, then the page of past
    /// meetings of each year in `years` before the calendar's first: one request plus one per such
    /// year, at the client's pace. The years each page holds are read from the pages, so a year
    /// that moves from the calendar to the pages of past years is read from where it is. Years
    /// after the calendar's last have no meetings yet. The reader is checked from 2008: see the
    /// [module documentation](super#years) for earlier years.
    ///
    /// Reads no statement: [`statement_release`](Self::statement_release) reads one.
    ///
    /// # Errors
    /// - [`FederalReserveError::InvalidInput`] if `years` starts after it ends.
    /// - [`FederalReserveError::PageChanged`] if a page does not read: see the
    ///   [module documentation](super#what-the-pages-say).
    /// - [`FederalReserveError::NotFound`] for a year with no page of past meetings.
    /// - [`FederalReserveError::TooLarge`], [`FederalReserveError::Api`] or
    ///   [`FederalReserveError::Http`] for an answer that is not the page.
    pub async fn fomc_meetings(
        &self,
        years: RangeInclusive<i16>,
    ) -> Result<Vec<FomcMeeting>, FederalReserveError> {
        if years.start() > years.end() {
            return Err(FederalReserveError::invalid_input(format!(
                "the years {} to {} start after they end",
                years.start(),
                years.end()
            )));
        }
        let (page, url) = self.page(CALENDAR_PATH).await?;
        let mut calendar = meetings::parse_calendar(&page)
            .map_err(|message| FederalReserveError::page_changed(&url, message))?;
        // The calendar lists at least one year, so it has a first and a last.
        let (first, last) = match (calendar.keys().next(), calendar.keys().next_back()) {
            (Some(&first), Some(&last)) => (first, last),
            _ => return Err(FederalReserveError::page_changed(&url, "it lists no year")),
        };
        let mut found = Vec::new();
        for year in years {
            if let Some(meetings) = calendar.remove(&year) {
                found.extend(meetings);
            } else if year < first {
                let path = format!("/monetarypolicy/fomchistorical{year}.htm");
                let (page, url) = self.page(&path).await?;
                found.extend(
                    meetings::parse_historical(&page, year)
                        .map_err(|message| FederalReserveError::page_changed(&url, message))?,
                );
            } else if year < last {
                return Err(FederalReserveError::page_changed(
                    &url,
                    format!("it lists {first} to {last} but no meeting in {year}"),
                ));
            }
        }
        found.sort_by_key(|meeting| meeting.first_day);
        Ok(found)
    }

    /// When the policy statement `statement` was released, read from its press release: one
    /// request.
    ///
    /// # Errors
    /// - [`FederalReserveError::PageChanged`] if the page's date or release line does not read.
    /// - [`FederalReserveError::NotFound`] if the page is gone.
    /// - [`FederalReserveError::TooLarge`], [`FederalReserveError::Api`] or
    ///   [`FederalReserveError::Http`] for an answer that is not the page.
    pub async fn statement_release(
        &self,
        statement: &StatementLink,
    ) -> Result<StatementRelease, FederalReserveError> {
        let (page, url) = self.page(statement.path()).await?;
        release::parse_release(&page)
            .map_err(|message| FederalReserveError::page_changed(&url, message))
    }

    /// The text of the page at `path`, and its URL. The pages declare no character set; what
    /// the reader reads of them is ASCII, so any byte that is not UTF-8 is replaced.
    async fn page(&self, path: &str) -> Result<(String, String), FederalReserveError> {
        let url = format!("{}{path}", self.base_url);
        self.pacer.wait().await;
        let body = get_page(&self.http, &url, MAX_BODY_BYTES)
            .await
            .map_err(|e| match e {
                FileError::Transport(e) => FederalReserveError::Http {
                    message: message_with_causes(&e),
                },
                FileError::Redirect { status, location } => FederalReserveError::Api {
                    status,
                    message: format!(
                        "{url} redirects to {}",
                        truncate_str(location.as_deref().unwrap_or("nowhere"), MESSAGE_BYTES)
                    ),
                },
                FileError::Status { status, .. } if status == StatusCode::NOT_FOUND => {
                    FederalReserveError::NotFound { url: url.clone() }
                }
                FileError::Status { status, body, .. } => FederalReserveError::Api {
                    status: status.as_u16(),
                    message: truncate_str(&body, MESSAGE_BYTES),
                },
                // `get_page` never answers this: a page is what it asks for.
                FileError::Page { content_type } => FederalReserveError::page_changed(
                    &url,
                    format!("it answered {content_type} where a page was expected"),
                ),
                FileError::TooLarge => FederalReserveError::TooLarge {
                    url: url.clone(),
                    limit: MAX_BODY_BYTES,
                },
            })?;
        let page = String::from_utf8(body)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
        Ok((page, url))
    }
}

impl std::fmt::Debug for FederalReserveClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FederalReserveClient")
            .field("base_url", &self.base_url)
            .field("pacer", &self.pacer)
            .finish_non_exhaustive()
    }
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
            let client = FederalReserveClient::new()
                .unwrap()
                .with_base_url(&url)
                .unwrap()
                .with_network(from_loopback_2())
                .unwrap();
            let _ = client.fomc_meetings(2024..=2024).await;
        })
        .await;

        assert_eq!(peer, LOOPBACK_2);
    }

    /// A refused connection's error says why, not only that sending the request failed.
    #[tokio::test]
    async fn a_refused_connection_keeps_its_cause_in_the_message() {
        let (_port, url, refusal) = crate::exchange::http::refused_test::refusing_server();
        let client = FederalReserveClient::new()
            .unwrap()
            .with_base_url(&url)
            .unwrap();

        let error = client.fomc_meetings(2024..=2024).await.unwrap_err();

        assert!(
            matches!(&error, FederalReserveError::Http { message } if message.contains(&refusal)),
            "{error:?}"
        );
    }

    #[test]
    fn the_pace_is_one_request_a_second_unless_set() {
        let client = FederalReserveClient::new().unwrap();
        assert_eq!(client.pacer.interval(), Duration::from_secs(1));
        let fast = client.with_max_requests_per_second(NonZeroU32::new(4).unwrap());
        assert_eq!(fast.pacer.interval(), Duration::from_millis(250));
    }
}
