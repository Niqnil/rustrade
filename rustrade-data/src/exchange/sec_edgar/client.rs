//! The HTTP client for EDGAR's submissions API and filing archive.

use super::{
    Cik,
    error::SecEdgarError,
    filings::{self, Columns, Filing, PageRef, Releases, Submissions},
};
use crate::{
    earnings::{EarningsProvider, EarningsRelease, ReleaseSource, ReleaseStatus, ReleaseTiming},
    exchange::{
        http::{
            MAX_ERROR_BODY_DOWNLOAD_BYTES, client_builder, http_base_url, interval,
            read_body_capped,
        },
        new_york,
        pacer::Pacer,
    },
};
use jiff::{SignedDuration, Timestamp, civil::Date};
use rustrade_instrument::calendar::SessionCalendar;
use rustrade_integration::error::message_with_causes;
use rustrade_integration::protocol::network::NetworkOptions;
use serde::{Deserialize, de::DeserializeOwned};
use smol_str::SmolStr;
use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc, time::Duration};

/// Where SEC serves its website and filing archive.
pub const DEFAULT_WWW_URL: &str = "https://www.sec.gov";

/// Where SEC serves its JSON APIs.
pub const DEFAULT_DATA_URL: &str = "https://data.sec.gov";

/// SEC's limit on automated requests per second, across all of a sender's clients.
pub const SEC_MAX_REQUESTS_PER_SECOND: u32 = 10;

/// The client's default pace: one request a second under SEC's limit.
const DEFAULT_REQUESTS_PER_SECOND: NonZeroU32 = match NonZeroU32::new(9) {
    Some(rate) => rate,
    None => unreachable!(),
};

/// How long a filing's date can trail the New York date of its acceptance, which dates its
/// release. EDGAR dates a filing accepted after 17:30 the next business day, so a weekend and a
/// holiday put up to four calendar days between them; the rest is margin for closures. Releases
/// whose 8-K is dated later than this after the requested range are not read.
const MAX_FILING_LAG: SignedDuration = SignedDuration::from_hours(192);

/// Noon UTC on 2026-01-15 and on 2026-07-15: New York's standard and its daylight time.
const NEW_YORK_PROBES: [Timestamp; 2] = [
    Timestamp::constant(1_768_478_400, 0),
    Timestamp::constant(1_784_116_800, 0),
];

/// The period [`SEC_MAX_REQUESTS_PER_SECOND`] and the client's pace count over.
const SECOND: Duration = Duration::from_secs(1);

/// A client for SEC EDGAR: company tickers, and earnings releases from each company's filings.
///
/// # User-Agent
/// SEC requires every automated request to declare who sends it, in the User-Agent: a name (a
/// person's, a company's or an application's) and a contact email, such as
/// `"Sample Company Name admin@example.com"`. [`new`](Self::new) takes it from the caller and
/// sends it on every request. SEC refuses requests without a declaration it accepts
/// ([`SecEdgarError::Refused`]).
///
/// # Request rate
/// SEC allows at most [`SEC_MAX_REQUESTS_PER_SECOND`] requests a second from one sender, and
/// blocks a sender over it for a while ([`SecEdgarError::Refused`]). This client spaces its
/// requests evenly, at most 9 a second by default
/// ([`with_max_requests_per_second`](Self::with_max_requests_per_second)). Clones share the pace;
/// separate clients, or other programs sending under the same declaration, do not, and their
/// requests add up against SEC's limit.
///
/// # Errors and retries
/// The client does not retry; see [`SecEdgarError::is_transient`].
#[derive(Clone)]
pub struct SecEdgarClient {
    /// Holds the User-Agent as a default header. `Debug` leaves it out: `reqwest::Client` prints
    /// its default headers, which would put the contact email in logs.
    http: reqwest::Client,
    /// The checked User-Agent, kept to build the HTTP client again with other network options
    /// ([`build_http`](Self::build_http)). `Debug` leaves it out, as it holds the contact email.
    user_agent: String,
    www_url: String,
    data_url: String,
    pacer: Arc<Pacer>,
    /// Times releases against each day's session; `None` for the fixed 09:30 to 16:00.
    calendar: Option<Arc<dyn SessionCalendar>>,
}

impl SecEdgarClient {
    /// A client sending `user_agent` on every request, to SEC's own servers.
    ///
    /// `user_agent` must name the sender and give a contact email, separated by a space (see
    /// ["User-Agent"](Self#user-agent)); it is refused otherwise, before any request is sent.
    pub fn new(user_agent: &str) -> Result<Self, SecEdgarError> {
        let user_agent = user_agent.trim();
        let words: Vec<&str> = user_agent.split_whitespace().collect();
        let has_email = words.iter().any(|word| is_email(word));
        if words.len() < 2 || !has_email {
            return Err(SecEdgarError::invalid_input(
                "the User-Agent must name the sender and give a contact email, \
                 e.g. \"Sample Company Name admin@example.com\"",
            ));
        }
        let http = Self::build_http(user_agent, &NetworkOptions::default())?;
        Ok(Self {
            http,
            user_agent: user_agent.to_owned(),
            www_url: DEFAULT_WWW_URL.to_owned(),
            data_url: DEFAULT_DATA_URL.to_owned(),
            pacer: Arc::new(Pacer::new(interval(SECOND, DEFAULT_REQUESTS_PER_SECOND))),
            calendar: None,
        })
    }

    /// The same client timing each release against the session `calendar` gives for its day
    /// ([`ReleaseTiming::from_session_calendar`]), in place of a fixed 09:30 to 16:00
    /// ([`ReleaseTiming::from_new_york_time`]). A release after an early close, or at any time on
    /// a weekend or a holiday, is then [`ReleaseTiming::AfterClose`].
    ///
    /// Give the regular session of the US equity exchanges, with their holidays and early closes
    /// for every date asked for. The client can tell neither a missing holiday nor a missing early
    /// close: a calendar that does not list one times that day's releases as on a regular day.
    ///
    /// # Errors
    /// [`SecEdgarError::InvalidInput`] if the calendar's zone does not keep New York time, by
    /// which releases are dated. It is compared at one winter and one summer instant of 2026, so a
    /// zone that differs from New York only at other times is not detected.
    pub fn with_session_calendar(
        self,
        calendar: Arc<dyn SessionCalendar>,
    ) -> Result<Self, SecEdgarError> {
        // Compared by the wall clock in winter and in summer, not by name, which has aliases.
        let keeps_new_york_time = NEW_YORK_PROBES
            .into_iter()
            .all(|at| calendar.zone().to_datetime(at) == new_york::wall_clock(at));
        if !keeps_new_york_time {
            return Err(SecEdgarError::invalid_input(format!(
                "the session calendar's zone, {:?}, does not keep New York time",
                calendar.zone()
            )));
        }
        Ok(Self {
            calendar: Some(calendar),
            ..self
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
    /// [`SecEdgarError::InvalidInput`] if the HTTP client cannot be built with them.
    pub fn with_network(self, network: NetworkOptions) -> Result<Self, SecEdgarError> {
        Ok(Self {
            http: Self::build_http(&self.user_agent, &network)?,
            ..self
        })
    }

    /// The HTTP client every request goes through, sending `user_agent` and making its
    /// connections as `network` says.
    fn build_http(
        user_agent: &str,
        network: &NetworkOptions,
    ) -> Result<reqwest::Client, SecEdgarError> {
        client_builder(network)
            .user_agent(user_agent)
            .build()
            .map_err(|e| {
                // A User-Agent with characters a header cannot carry fails here.
                SecEdgarError::invalid_input(format!(
                    "building the HTTP client: {}",
                    message_with_causes(&e)
                ))
            })
    }

    /// The same client sending its requests to other servers in place of
    /// [`DEFAULT_WWW_URL`] and [`DEFAULT_DATA_URL`], such as a test server or a mirror.
    ///
    /// Each URL must be `http` or `https`; a trailing `/` is ignored. Clones keep sharing the
    /// pace.
    pub fn with_base_urls(self, www_url: &str, data_url: &str) -> Result<Self, SecEdgarError> {
        Ok(Self {
            www_url: base_url(www_url)?,
            data_url: base_url(data_url)?,
            ..self
        })
    }

    /// The same client sending at most `rate` requests a second. A fresh pace: clones made
    /// before this call keep sharing the old one.
    ///
    /// A rate above [`SEC_MAX_REQUESTS_PER_SECOND`] is refused.
    pub fn with_max_requests_per_second(self, rate: NonZeroU32) -> Result<Self, SecEdgarError> {
        if rate.get() > SEC_MAX_REQUESTS_PER_SECOND {
            return Err(SecEdgarError::invalid_input(format!(
                "{rate} requests a second is over SEC's limit of {SEC_MAX_REQUESTS_PER_SECOND}"
            )));
        }
        Ok(Self {
            pacer: Arc::new(Pacer::new(interval(SECOND, rate))),
            ..self
        })
    }

    /// Every ticker EDGAR maps to a company, in SEC's order. One request.
    ///
    /// A company can have several tickers (share classes) under one CIK. SEC updates the list as
    /// companies change; it holds current tickers only, so a delisted company's ticker is absent.
    pub async fn company_tickers(&self) -> Result<Vec<CompanyTicker>, SecEdgarError> {
        #[derive(Deserialize)]
        struct Entry {
            cik_str: u64,
            ticker: SmolStr,
            title: String,
        }
        let url = format!("{}/files/company_tickers.json", self.www_url);
        let entries: BTreeMap<String, Entry> = self.get_json(&url).await?;
        let mut indexed = entries
            .into_iter()
            .map(|(index, entry)| {
                let index: u64 = index.parse().map_err(|_| {
                    SecEdgarError::decode(format!("company ticker index {index:?}"))
                })?;
                Ok((
                    index,
                    CompanyTicker {
                        cik: Cik::new(entry.cik_str),
                        ticker: entry.ticker,
                        title: entry.title,
                    },
                ))
            })
            .collect::<Result<Vec<_>, SecEdgarError>>()?;
        indexed.sort_by_key(|(index, _)| *index);
        Ok(indexed.into_iter().map(|(_, ticker)| ticker).collect())
    }

    /// The earnings releases of one company dated from `from` to `to` (both inclusive, New York
    /// dates), oldest first, each as an [`EarningsRelease`] keyed by `symbol`.
    ///
    /// `ciks` are the registrants the company has filed under: usually one, from
    /// [`company_tickers`](Self::company_tickers). A company that reorganised under a new holding
    /// company has its history since the succession under the new CIK and its earlier history
    /// under the old one; pass both to read across it. Their filing indices are merged before
    /// releases are paired with their reports, so a release filed under one CIK pairs with a
    /// report filed under the other, and a report both registrants filed jointly is paired once.
    /// A CIK passed twice is read once.
    ///
    /// See the [module documentation](super#earnings-releases) for how a release is found and
    /// dated, and what is missed. Every record has status [`ReleaseStatus::Reported`], and
    /// [`known_at`](EarningsRelease::known_at) at its filing's acceptance.
    ///
    /// **The newest period is missing until its 10-Q or 10-K is filed**, which can be weeks after
    /// its release. A range ending today therefore usually ends at the last period whose report is
    /// filed.
    ///
    /// # Requests
    /// For each CIK, one for its filing index, and one for each page of older filings the range
    /// reaches (a company that files often can have dozens). When the range starts before a
    /// succession notice that no report read precedes, older pages are read too, newest first
    /// across the CIKs, until a report before the notice turns up or none is left.
    ///
    /// # Errors
    /// - [`SecEdgarError::InvalidInput`] if `ciks` is empty or `from` is after `to`.
    /// - [`SecEdgarError::NotFound`] if SEC knows no company with one of `ciks`, or an index page
    ///   a company's index lists is missing.
    /// - [`SecEdgarError::Decode`] if an index is malformed, or the acceptance time of a release
    ///   filed in the range or days after it cannot be read (an empty one included).
    /// - [`SecEdgarError::SuccessionGap`] if the range starts before one of `ciks` filed a
    ///   succession notice, and none of `ciks` has a quarterly or annual report filed before it:
    ///   the releases before it are under a CIK not passed. With several, it names the earliest.
    /// - [`SecEdgarError::SessionCalendar`] if a calendar is set
    ///   ([`with_session_calendar`](Self::with_session_calendar)) and cannot say what session the
    ///   day of a release in the range has.
    /// - [`SecEdgarError::ForeignPrivateIssuer`] if the companies file 20-F, 40-F and 6-K
    ///   reports, naming the first of `ciks` that does.
    /// - Any request's error.
    pub async fn earnings_releases(
        &self,
        ciks: &[Cik],
        symbol: impl Into<SmolStr>,
        from: Date,
        to: Date,
    ) -> Result<Vec<EarningsRelease>, SecEdgarError> {
        if ciks.is_empty() {
            return Err(SecEdgarError::invalid_input("no CIK"));
        }
        if from > to {
            return Err(SecEdgarError::invalid_input(format!(
                "range starts {from}, after it ends {to}"
            )));
        }
        let symbol = symbol.into();

        let mut indices: Vec<CompanyIndex> = Vec::with_capacity(ciks.len());
        for &cik in ciks {
            if indices.iter().all(|index| index.cik != cik) {
                indices.push(self.company_index(cik, from).await?);
            }
        }
        let observed_at = Timestamp::now();

        // An earlier report may be on a page older than the range: read those newest first,
        // across the companies, until every notice is covered or none is left.
        let mut older: Vec<(usize, PageRef)> = indices
            .iter_mut()
            .enumerate()
            .flat_map(|(at, index)| {
                std::mem::take(&mut index.older)
                    .into_iter()
                    .map(move |page| (at, page))
            })
            .collect();
        older.sort_by_key(|(_, page)| std::cmp::Reverse(page.filing_to));
        for (at, page) in older {
            if Self::uncovered_succession(&indices, from).is_none() {
                break;
            }
            let filings = self.index_page(&page).await?;
            indices[at].filings.extend(filings);
        }
        if let Some((cik, notice)) = Self::uncovered_succession(&indices, from) {
            return Err(SecEdgarError::SuccessionGap {
                cik,
                notice_filed_on: notice.filed,
                notice: notice.accession_number.clone(),
            });
        }

        // Pairing finds foreign reports only if one of the indices holds them, so the first
        // CIK's is a fallback never taken.
        let foreign = indices
            .iter()
            .find(|index| filings::files_foreign_reports(&index.filings))
            .map_or(indices[0].cik, |index| index.cik);
        // A joint filing is in each filer's index; pairing takes one filing per period, so it
        // still gives one release.
        let merged: Vec<Filing> = indices
            .into_iter()
            .flat_map(|index| index.filings)
            .collect();
        let pairs = match filings::releases(&merged) {
            Releases::Paired(pairs) => pairs,
            Releases::ForeignPrivateIssuer => {
                return Err(SecEdgarError::ForeignPrivateIssuer { cik: foreign });
            }
        };

        let mut releases = Vec::new();
        // A release is filed on or after its date, and within `MAX_FILING_LAG` of it.
        let last_filed = to.checked_add(MAX_FILING_LAG).unwrap_or(Date::MAX);
        for (period_end, filing) in pairs
            .into_iter()
            .filter(|(_, filing)| filing.filed >= from && filing.filed <= last_filed)
        {
            let known_at = filings::acceptance(filing)?;
            let local = new_york::wall_clock(known_at);
            let date = local.date();
            if date < from || date > to {
                continue;
            }
            let timing = match &self.calendar {
                Some(calendar) => ReleaseTiming::from_session_calendar(known_at, calendar.as_ref())
                    .map_err(|source| SecEdgarError::SessionCalendar {
                        accession_number: filing.accession_number.clone(),
                        released_at: known_at,
                        source,
                    })?,
                None => ReleaseTiming::from_new_york_time(local.time()),
            };
            releases.push(EarningsRelease::new(
                symbol.clone(),
                period_end,
                date,
                timing,
                ReleaseStatus::Reported,
                known_at,
                ReleaseSource::new(EarningsProvider::SecEdgar, observed_at)
                    .with_record_id(filing.accession_number.as_str()),
            ));
        }
        releases.sort_by_key(|release| (release.date, release.known_at));
        Ok(releases)
    }

    /// The filings of company `cik` on the index pages a range starting `from` reaches, with the
    /// older pages left unread.
    async fn company_index(&self, cik: Cik, from: Date) -> Result<CompanyIndex, SecEdgarError> {
        let url = format!("{}/submissions/CIK{cik}.json", self.data_url);
        let submissions: Submissions = self.get_json(&url).await?;
        let mut filings = submissions.filings.recent.into_filings()?;
        // A page whose newest filing predates the range holds neither a release in it nor the
        // reports that pair one: both are filed on or after the release.
        let (reached, older): (Vec<PageRef>, Vec<PageRef>) = submissions
            .filings
            .files
            .into_iter()
            .partition(|page| page.filing_to >= from);
        for page in &reached {
            filings.extend(self.index_page(page).await?);
        }
        Ok(CompanyIndex {
            cik,
            filings,
            older,
        })
    }

    async fn index_page(&self, page: &PageRef) -> Result<Vec<Filing>, SecEdgarError> {
        if page.name.contains('/') {
            return Err(SecEdgarError::decode(format!(
                "filing index page name {:?}",
                page.name
            )));
        }
        let url = format!("{}/submissions/{}", self.data_url, page.name);
        let columns: Columns = self.get_json(&url).await?;
        columns.into_filings()
    }

    /// The earliest succession notice among `indices` that a range starting `from` reaches
    /// before any report read: see [`filings::uncovered_succession`].
    fn uncovered_succession(indices: &[CompanyIndex], from: Date) -> Option<(Cik, &Filing)> {
        let first_report = filings::first_report_filed(indices.iter().flat_map(|i| &i.filings));
        indices
            .iter()
            .filter_map(|index| {
                filings::uncovered_succession(&index.filings, first_report, from)
                    .map(|notice| (index.cik, notice))
            })
            .min_by(|(_, a), (_, b)| (a.filed, &a.acceptance).cmp(&(b.filed, &b.acceptance)))
    }

    async fn get_json<T: DeserializeOwned>(&self, url: &str) -> Result<T, SecEdgarError> {
        let body = self.get_text(url).await?;
        serde_json::from_str(&body).map_err(|e| SecEdgarError::decode(format!("{url}: {e}")))
    }

    async fn get_text(&self, url: &str) -> Result<String, SecEdgarError> {
        self.pacer.wait().await;
        let transport = |e: reqwest::Error| SecEdgarError::Http {
            message: message_with_causes(&e),
        };
        let response = self.http.get(url).send().await.map_err(transport)?;
        let status = response.status();
        if !status.is_success() {
            let body = read_body_capped(response, MAX_ERROR_BODY_DOWNLOAD_BYTES)
                .await
                .unwrap_or_default();
            return Err(SecEdgarError::from_status(status.as_u16(), url, &body));
        }
        response.text().await.map_err(transport)
    }
}

impl std::fmt::Debug for SecEdgarClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecEdgarClient")
            .field("www_url", &self.www_url)
            .field("data_url", &self.data_url)
            .field("pacer", &self.pacer)
            .field("calendar", &self.calendar)
            .finish_non_exhaustive()
    }
}

/// One ticker of a company, from SEC's ticker list.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CompanyTicker {
    /// The company's EDGAR identifier.
    pub cik: Cik,
    /// The ticker symbol.
    pub ticker: SmolStr,
    /// The company's name as EDGAR records it.
    pub title: String,
}

/// One company's filings read from its index, and the older index pages not read.
struct CompanyIndex {
    cik: Cik,
    filings: Vec<Filing>,
    older: Vec<PageRef>,
}

/// Whether `word` looks like an email address: something on each side of one `@`, and a dot in
/// the domain.
fn is_email(word: &str) -> bool {
    match word.split_once('@') {
        Some((local, domain)) => {
            !local.is_empty()
                && !domain.contains('@')
                && domain
                    .split_once('.')
                    .is_some_and(|(name, tld)| !name.is_empty() && !tld.is_empty())
        }
        None => false,
    }
}

fn base_url(text: &str) -> Result<String, SecEdgarError> {
    http_base_url(text).map_err(SecEdgarError::invalid_input)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    /// The HTTP client `with_network` builds sends the User-Agent the client was made with.
    #[tokio::test]
    async fn the_client_built_for_network_options_keeps_the_user_agent() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(wiremock::ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let client = SecEdgarClient::new("Sample Company admin@example.com")
            .unwrap()
            .with_base_urls(&server.uri(), &server.uri())
            .unwrap()
            .with_network(NetworkOptions::default().with_connect_timeout(Duration::from_secs(5)))
            .unwrap();

        let _ = client.company_tickers().await;

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers.get("user-agent").unwrap(),
            "Sample Company admin@example.com"
        );
    }

    /// The options reach the client every request goes through, and setting them keeps the base
    /// URL set before.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn requests_connect_from_the_network_options_local_address() {
        use crate::exchange::http::network_test::{LOOPBACK_2, from_loopback_2, peer_of};

        let peer = peer_of(|url| async move {
            let client = SecEdgarClient::new("Sample Company admin@example.com")
                .unwrap()
                .with_base_urls(&url, &url)
                .unwrap()
                .with_network(from_loopback_2())
                .unwrap();
            let _ = client.company_tickers().await;
        })
        .await;

        assert_eq!(peer, LOOPBACK_2);
    }

    /// A refused connection's error says why, not only that sending the request failed.
    #[tokio::test]
    async fn a_refused_connection_keeps_its_cause_in_the_message() {
        let (_port, url, refusal) = crate::exchange::http::refused_test::refusing_server();
        let client = SecEdgarClient::new("Sample Company admin@example.com")
            .unwrap()
            .with_base_urls(&url, &url)
            .unwrap();

        let error = client.company_tickers().await.unwrap_err();

        assert!(
            matches!(&error, SecEdgarError::Http { message } if message.contains(&refusal)),
            "{error:?}"
        );
    }

    #[test]
    fn a_user_agent_needs_a_name_and_an_email() {
        for good in [
            "Sample Company Name admin@example.com",
            "rustrade someone@example.org",
            "  someone@example.org  My App ",
        ] {
            assert!(SecEdgarClient::new(good).is_ok(), "{good:?}");
        }
        for bad in [
            "",
            "someone@example.com",
            "My App",
            "My App admin@",
            "My App @example.com",
            "My App admin@localhost",
            "My App admin@.com",
            "My App admin@example.",
            "My App a@b@example.com",
            "My App admin@example.com\u{7}",
        ] {
            assert!(
                matches!(
                    SecEdgarClient::new(bad),
                    Err(SecEdgarError::InvalidInput { .. })
                ),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn debug_does_not_print_the_user_agent() {
        let client = SecEdgarClient::new("Sample Company admin@example.com").unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains("admin@example.com"), "{debug}");
        assert!(debug.starts_with("SecEdgarClient"), "{debug}");
        assert!(debug.contains(DEFAULT_DATA_URL), "{debug}");
    }

    #[test]
    fn base_urls_must_be_http_and_lose_a_trailing_slash() {
        let client = SecEdgarClient::new("App admin@example.com").unwrap();
        let client = client
            .with_base_urls("http://127.0.0.1:1/", "https://data.example/")
            .unwrap();
        assert_eq!(client.www_url, "http://127.0.0.1:1");
        assert_eq!(client.data_url, "https://data.example");
        for bad in ["ftp://sec.gov", "not a url"] {
            assert!(matches!(
                client.clone().with_base_urls(bad, "https://data.sec.gov"),
                Err(SecEdgarError::InvalidInput { .. })
            ));
            assert!(matches!(
                client.clone().with_base_urls("https://www.sec.gov", bad),
                Err(SecEdgarError::InvalidInput { .. })
            ));
        }
    }

    #[test]
    fn a_rate_over_secs_limit_is_refused() {
        let client = SecEdgarClient::new("App admin@example.com").unwrap();
        assert_eq!(client.pacer.interval(), Duration::from_secs(1) / 9);
        let at_limit = NonZeroU32::new(SEC_MAX_REQUESTS_PER_SECOND).unwrap();
        let fast = client
            .clone()
            .with_max_requests_per_second(at_limit)
            .unwrap();
        assert_eq!(fast.pacer.interval(), Duration::from_millis(100));
        assert!(!Arc::ptr_eq(&fast.pacer, &client.pacer));
        let over = NonZeroU32::new(SEC_MAX_REQUESTS_PER_SECOND + 1).unwrap();
        assert!(matches!(
            client.with_max_requests_per_second(over),
            Err(SecEdgarError::InvalidInput { .. })
        ));
    }
}
