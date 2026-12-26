//! Live checks against the Board's website.
//!
//! `#[ignore]`d: they reach www.federalreserve.gov. No key is needed. Run with
//! `cargo test -p rustrade-data --features federal-reserve --test federal_reserve_live --
//! --ignored`.
//!
//! About 185 requests at the client's default pace of one a second, so about three minutes: the
//! calendar, the pages of 2008 to 2020, and every policy statement's press release from 2008 on.
//! The checks assert what the mocked tests cannot: that every page and press release the Board
//! serves today still reads, in every kind of meeting and release line it uses.

#![cfg(feature = "federal-reserve")]
// Tests use unwrap/expect for concise failure messages; panics are the intended failure mode.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use jiff::{SignedDuration, Timestamp, civil::date};
use rustrade_data::exchange::federal_reserve::{FederalReserveClient, FomcMeetingKind};
use rustrade_instrument::zone;

/// One test, so one client and one pace cover every request.
#[tokio::test]
#[ignore = "reaches www.federalreserve.gov"]
async fn every_meeting_and_statement_since_2008_reads() {
    let client = FederalReserveClient::new().unwrap();
    let meetings = client.fomc_meetings(2008..=2030).await.unwrap();

    assert!(
        meetings
            .windows(2)
            .all(|w| w[0].first_day <= w[1].first_day)
    );
    for year in 2008..=2026 {
        let scheduled = meetings
            .iter()
            .filter(|meeting| {
                meeting.first_day.year() == year && meeting.kind == FomcMeetingKind::Scheduled
            })
            .count();
        // Eight scheduled meetings a year; March 2020's cancelled one is not counted.
        assert!((7..=8).contains(&scheduled), "{year}: {scheduled}");
    }
    let kinds = [
        FomcMeetingKind::Unscheduled,
        FomcMeetingKind::ConferenceCall,
        FomcMeetingKind::NotationVote,
        FomcMeetingKind::Cancelled,
    ];
    for kind in kinds {
        assert!(
            meetings.iter().any(|meeting| meeting.kind == kind),
            "{kind:?}"
        );
    }
    // Every scheduled meeting held has its statement: a link the reader dropped would read as none.
    let yesterday = zone::new_york()
        .to_datetime(Timestamp::now())
        .date()
        .yesterday()
        .unwrap();
    let missing: Vec<_> = meetings
        .iter()
        .filter(|meeting| {
            meeting.kind == FomcMeetingKind::Scheduled
                && meeting.last_day < yesterday
                && meeting.statement.is_none()
        })
        .map(|meeting| meeting.last_day)
        .collect();
    assert!(missing.is_empty(), "held with no statement: {missing:?}");
    // Only meetings not yet held can be tentative, and the next one is not.
    assert!(
        meetings
            .iter()
            .filter(|meeting| meeting.tentative)
            .all(|meeting| meeting.statement.is_none())
    );

    let mut timed_before_2016 = Vec::new();
    for meeting in meetings
        .iter()
        .filter(|meeting| meeting.last_day >= date(2008, 1, 1))
    {
        let Some(statement) = &meeting.statement else {
            continue;
        };
        let release = client.statement_release(statement).await.unwrap();
        // A statement comes out on its meeting's last day or after it: the next day (2 March
        // 2020's), or a week later (the 4 October 2019 unscheduled meeting's, on the 11th).
        let after = release.date - meeting.last_day;
        assert!(
            (0..=7).contains(&after.get_days()),
            "{statement}: {} for {}",
            release.date,
            meeting.last_day
        );
        match release.released_at {
            Some(instant) => {
                let noon = zone::new_york()
                    .to_timestamp(release.date.at(12, 0, 0, 0))
                    .unwrap();
                let gap = instant.duration_since(noon).abs();
                assert!(gap < SignedDuration::from_hours(13), "{statement}");
                if release.date.year() < 2016 {
                    timed_before_2016.push((release.date, instant));
                }
            }
            None => assert!(release.date.year() < 2016, "{statement} states no time"),
        }
    }
    // Before 2016 only two state a time: the coordinated rate cut of 8 October 2008 (7:00 a.m.
    // EDT) and the conference call of 9 May 2010 (9:15 p.m. EDT).
    assert_eq!(
        timed_before_2016,
        [
            (date(2008, 10, 8), "2008-10-08T11:00:00Z".parse().unwrap()),
            (date(2010, 5, 9), "2010-05-10T01:15:00Z".parse().unwrap()),
        ]
    );
}
