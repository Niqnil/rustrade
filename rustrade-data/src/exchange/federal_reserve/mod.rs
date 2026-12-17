//! Federal Reserve (behind the `federal-reserve` feature): the Federal Open Market Committee's
//! meetings, and when each policy statement was released, read from the Board's own website.
//!
//! [`FederalReserveClient::fomc_meetings`] reads the meetings of a range of years: their dates,
//! [kind](FomcMeetingKind), whether projections go with them, whether they are still tentative,
//! and the link to the policy statement each issued. [`FederalReserveClient::statement_release`]
//! reads one statement's press release for when it was released. No account or key is needed.
//!
//! # Data use
//! The Board's website states that its information is in the public domain unless otherwise
//! indicated, and asks that the Board be cited as the source:
//! <https://www.federalreserve.gov/disclaimer.htm>.
//!
//! # What the pages say
//! - **Kinds.** Besides its scheduled meetings, the Committee has held unscheduled meetings,
//!   conference calls (often between 2008 and 2011) and notation votes, and has cancelled a
//!   scheduled meeting (March 2020). A label the reader does not know fails the read with
//!   [`FederalReserveError::PageChanged`], naming it, rather than being guessed at.
//! - **Statements** are the links a page gives as the policy statement, never built from a date:
//!   a statement can come out after its meeting (the next day for the unscheduled meeting of
//!   2 March 2020; a week later for that of 4 October 2019), and a press release named like one
//!   can be something else. Some meetings issued none (a cancelled meeting, many conference calls
//!   and notation votes), and a release such as a statement on the Committee's longer-run goals is
//!   not a policy statement.
//! - **Projections** (the Summary of Economic Projections): marked with a `*` on the current
//!   calendar, which for a meeting not yet held is the plan ("unless otherwise decided by the
//!   Committee"), and on the pages of past years by a link to them.
//! - **Tentative.** "Each meeting date is tentative until confirmed at the meeting immediately
//!   preceding it." The page marks no meeting as tentative, so the reader applies that rule to the
//!   page with no clock: see [`FomcMeeting::tentative`].
//!
//! # Years
//! The reader is checked against every page from 2008 on and every statement's press release
//! from 2008 on. The Board's pages of past years go back to 1936, but the older ones link
//! statements in other forms (a folder rather than a page, or under an older press release path):
//! a year before 2008 can fail with [`FederalReserveError::PageChanged`], or give a statement link
//! whose press release does not read.
//!
//! # Release times
//! A statement's press release states the time it was released only from 2016 on. Those from
//! 2008 to 2015 say "For immediate release", with no time, apart from two: the rate cut of
//! 8 October 2008, coordinated with other central banks, states 7:00 a.m., and the conference call
//! of 9 May 2010 states 9:15 p.m. For the others the release has its date and no instant
//! ([`StatementRelease::released_at`] is `None`): any convention for the time, such as the
//! Committee's usual announcement time in those years, is the caller's to choose.
//!
//! # Point in time
//! The reader returns the pages as they stand when read: a meeting's statement appears once it
//! is posted, and a planned projection or a tentative date can change. It keeps no record of what
//! was known when.
//!
//! # Example
//! ```no_run
//! # #[cfg(feature = "federal-reserve")]
//! # async fn run() -> Result<(), rustrade_data::exchange::federal_reserve::FederalReserveError> {
//! use rustrade_data::exchange::federal_reserve::FederalReserveClient;
//!
//! let client = FederalReserveClient::new()?;
//! for meeting in client.fomc_meetings(2024..=2026).await? {
//!     let released_at = match &meeting.statement {
//!         Some(statement) => client.statement_release(statement).await?.released_at,
//!         None => None,
//!     };
//!     println!("{} {:?} {released_at:?}", meeting.last_day, meeting.kind);
//! }
//! # Ok(())
//! # }
//! ```

mod client;
mod error;
mod html;
mod meetings;
mod release;

pub use client::{DEFAULT_BASE_URL, FederalReserveClient, USER_AGENT};
pub use error::FederalReserveError;

use jiff::{Timestamp, civil::Date};
use serde::{Deserialize, Serialize};
use std::fmt;

/// One meeting of the Federal Open Market Committee, as the Board's calendar lists it.
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`FomcMeeting::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "MeetingFields")]
#[non_exhaustive]
pub struct FomcMeeting {
    /// The first day of the meeting.
    pub first_day: Date,
    /// The last day of the meeting, when its decision is made: the same as
    /// [`first_day`](Self::first_day) for a one-day meeting, a call or a vote.
    pub last_day: Date,
    /// What kind of meeting it is.
    pub kind: FomcMeetingKind,
    /// Whether a Summary of Economic Projections goes with it. For a meeting not yet held, the
    /// Committee's plan.
    pub projections: bool,
    /// Whether its date is still tentative: a scheduled meeting with no statement, whose
    /// scheduled meeting before it has none posted either (or that has none before it on the
    /// page). The scheduled meeting next to be held is confirmed; those after it are tentative.
    /// Always `false` for a meeting from the pages of past years.
    pub tentative: bool,
    /// The policy statement the meeting issued, as the page links it. `None` for a meeting not
    /// yet held or that issued none.
    pub statement: Option<StatementLink>,
}

impl FomcMeeting {
    /// A meeting with these fields, such as one saved from an earlier read or built for a test.
    ///
    /// # Errors
    /// [`FederalReserveError::InvalidInput`] if `last_day` is before `first_day`.
    pub fn new(
        first_day: Date,
        last_day: Date,
        kind: FomcMeetingKind,
        projections: bool,
        tentative: bool,
        statement: Option<StatementLink>,
    ) -> Result<Self, FederalReserveError> {
        if last_day < first_day {
            return Err(FederalReserveError::invalid_input(format!(
                "a meeting cannot end on {last_day}, before it starts on {first_day}"
            )));
        }
        Ok(Self {
            first_day,
            last_day,
            kind,
            projections,
            tentative,
            statement,
        })
    }
}

/// [`FomcMeeting`]'s fields as stored, checked through [`FomcMeeting::new`] when read back.
#[derive(Deserialize)]
struct MeetingFields {
    first_day: Date,
    last_day: Date,
    kind: FomcMeetingKind,
    projections: bool,
    tentative: bool,
    statement: Option<StatementLink>,
}

impl TryFrom<MeetingFields> for FomcMeeting {
    type Error = FederalReserveError;

    fn try_from(fields: MeetingFields) -> Result<Self, Self::Error> {
        Self::new(
            fields.first_day,
            fields.last_day,
            fields.kind,
            fields.projections,
            fields.tentative,
            fields.statement,
        )
    }
}

/// The kind of an FOMC meeting.
///
/// `#[non_exhaustive]`: kinds may be added without a major-version bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum FomcMeetingKind {
    /// One of the meetings scheduled for the year.
    Scheduled,
    /// A meeting called between the scheduled ones.
    Unscheduled,
    /// A conference call of the Committee.
    ConferenceCall,
    /// A decision taken by notation vote, without a meeting.
    NotationVote,
    /// A scheduled meeting that was cancelled.
    Cancelled,
}

/// The link to a policy statement's press release: its path on the Board's website, such as
/// `/newsevents/pressreleases/monetary20261209a.htm`.
///
/// Read from the calendar pages; [`FederalReserveClient::statement_release`] reads the page it
/// leads to. The pages of 2010 and before link statements under an older path,
/// `/newsevents/press/monetary/20100127a.htm`, which the site redirects to the newer one, over
/// plain `http`; the reader gives the newer path.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct StatementLink(String);

/// How the Board's own site is written in an absolute link to one of its pages.
const SITE_ORIGINS: [&str; 2] = [
    "https://www.federalreserve.gov",
    "http://www.federalreserve.gov",
];

/// The older path a statement's press release was linked under, before its file name.
const OLD_PRESS_RELEASES: &str = "/newsevents/press/monetary/";

/// The path press releases are under, before the file name's `monetary`.
const PRESS_RELEASES: &str = "/newsevents/pressreleases/monetary";

impl StatementLink {
    /// The link with path `path` on the Board's website, such as one saved from an earlier read.
    ///
    /// # Errors
    /// [`FederalReserveError::InvalidInput`] unless `path` starts with one `/`, ends with
    /// `.htm`, and holds only ASCII letters, digits, `/`, `-`, `_` and `.`.
    pub fn new(path: impl Into<String>) -> Result<Self, FederalReserveError> {
        let path = path.into();
        let valid = path.starts_with('/')
            && !path.starts_with("//")
            && path.ends_with(".htm")
            && path
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"/-_.".contains(&byte));
        if valid {
            Ok(Self(path))
        } else {
            Err(FederalReserveError::invalid_input(format!(
                "{path:?} is not the path of a page on the Board's website"
            )))
        }
    }

    /// A statement link as a calendar page writes it: a path, or an absolute link on the Board's
    /// site, under the older path or the newer.
    fn from_href(href: &str) -> Result<Self, String> {
        let path = SITE_ORIGINS
            .iter()
            .find_map(|origin| href.strip_prefix(origin))
            .unwrap_or(href);
        let path = match path.strip_prefix(OLD_PRESS_RELEASES) {
            Some(name) => format!("{PRESS_RELEASES}{name}"),
            None => path.to_owned(),
        };
        Self::new(path).map_err(|_| format!("the statement link {href:?} does not read"))
    }

    /// The path on the Board's website.
    pub fn path(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StatementLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for StatementLink {
    type Error = FederalReserveError;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        Self::new(path)
    }
}

impl From<StatementLink> for String {
    fn from(link: StatementLink) -> Self {
        link.0
    }
}

/// When a policy statement was released, as its press release states.
///
/// `#[non_exhaustive]`: fields may be added without a major-version bump. Build one with
/// [`StatementRelease::new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StatementRelease {
    /// The date the press release gives, in Washington.
    pub date: Date,
    /// The instant it was released, from the time and zone (`EST` or `EDT`) its "For release at"
    /// line states. `None` where it states none ("For immediate release", as from 2008 to 2015):
    /// see the [module documentation](self#release-times).
    pub released_at: Option<Timestamp>,
}

impl StatementRelease {
    /// A release with these fields, such as one saved from an earlier read or built for a test.
    pub fn new(date: Date, released_at: Option<Timestamp>) -> Self {
        Self { date, released_at }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Tests should panic on unexpected values.
mod tests {
    use super::*;

    #[test]
    fn a_statement_link_is_a_page_path_on_the_site() {
        let link = StatementLink::new("/newsevents/pressreleases/monetary20261209a.htm").unwrap();
        assert_eq!(
            link.path(),
            "/newsevents/pressreleases/monetary20261209a.htm"
        );
        assert_eq!(link.to_string(), link.path());
        for path in [
            "",
            "newsevents/pressreleases/monetary20261209a.htm",
            "//evil.example/a.htm",
            "/newsevents/pressreleases/monetary20261209a.pdf",
            "/a b.htm",
            "/a.htm?x=1",
            "https://www.federalreserve.gov/a.htm",
        ] {
            assert!(StatementLink::new(path).is_err(), "{path:?}");
        }
    }

    #[test]
    fn a_link_on_the_page_reads_as_its_newer_path() {
        let newer = "/newsevents/pressreleases/monetary20100127a.htm";
        for href in [
            "/newsevents/press/monetary/20100127a.htm",
            newer,
            "https://www.federalreserve.gov/newsevents/pressreleases/monetary20100127a.htm",
            "http://www.federalreserve.gov/newsevents/press/monetary/20100127a.htm",
        ] {
            assert_eq!(
                StatementLink::from_href(href).unwrap().path(),
                newer,
                "{href}"
            );
        }
        let error = StatementLink::from_href("https://example.com/a.htm").unwrap_err();
        assert!(error.contains("example.com"), "{error}");
    }

    #[test]
    fn a_statement_link_round_trips_through_serde_and_refuses_a_bad_path() {
        let link = StatementLink::new("/newsevents/pressreleases/monetary20261209a.htm").unwrap();
        let json = serde_json::to_string(&link).unwrap();
        assert_eq!(json, "\"/newsevents/pressreleases/monetary20261209a.htm\"");
        assert_eq!(serde_json::from_str::<StatementLink>(&json).unwrap(), link);
        assert!(serde_json::from_str::<StatementLink>("\"/a.pdf\"").is_err());
    }

    #[test]
    fn a_meeting_cannot_end_before_it_starts_built_or_read_back() {
        use jiff::civil::date;
        let one_day = FomcMeeting::new(
            date(2020, 3, 15),
            date(2020, 3, 15),
            FomcMeetingKind::Unscheduled,
            false,
            false,
            Some(StatementLink::new("/newsevents/pressreleases/monetary20200315a.htm").unwrap()),
        )
        .unwrap();
        let json = serde_json::to_string(&one_day).unwrap();
        assert_eq!(serde_json::from_str::<FomcMeeting>(&json).unwrap(), one_day);

        let reversed = FomcMeeting::new(
            date(2026, 1, 28),
            date(2026, 1, 27),
            FomcMeetingKind::Scheduled,
            false,
            false,
            None,
        );
        assert!(
            matches!(reversed, Err(FederalReserveError::InvalidInput { .. })),
            "{reversed:?}"
        );
        let json = json.replace("\"last_day\":\"2020-03-15\"", "\"last_day\":\"2020-03-14\"");
        assert!(json.contains("2020-03-14"), "{json}");
        assert!(serde_json::from_str::<FomcMeeting>(&json).is_err());
    }
}
