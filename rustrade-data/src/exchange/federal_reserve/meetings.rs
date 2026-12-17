//! Reading the FOMC's meetings from the Board's calendar pages.
//!
//! Two templates: the current calendar (`fomccalendars.htm`), one panel per year with one row per
//! meeting, and the pages of past years (`fomchistoricalYYYY.htm`), one `<h5>` heading per
//! meeting followed by its materials. Both write a meeting's dates and kind in the same words:
//! a month (`January`, or `Apr/May` for a meeting spanning two), the days (`27-28`, `31-1`, or
//! `31-August 1`), then the kind (`Meeting`, `Conference Call`, `(unscheduled)`,
//! `(cancelled)`, `(notation vote)`).

use super::{FomcMeeting, FomcMeetingKind, StatementLink, html};
use jiff::civil::Date;
use std::collections::BTreeMap;

/// The meetings on the current calendar page, by year, each year's in date order, with
/// [`FomcMeeting::tentative`] set by the page's rule (see [`mark_tentative`]).
///
/// # Errors
/// What did not read, for [`super::FederalReserveError::PageChanged`].
pub(super) fn parse_calendar(page: &str) -> Result<BTreeMap<i16, Vec<FomcMeeting>>, String> {
    let mut years = BTreeMap::new();
    let mut rest = page;
    while let Some(at) = html::find_tag(rest, "h4") {
        rest = &rest[at..];
        let heading_end = rest.find("</h4>").ok_or("a year's heading is not closed")?;
        let heading = html::text(&rest[..heading_end]);
        rest = &rest[heading_end..];
        // It ends at the next heading, or at the page's footer before that.
        let next = html::find_tag(rest, "h4").unwrap_or(rest.len());
        let panel_end = rest[..next].find("<footer").unwrap_or(next);
        let panel = &rest[..panel_end];
        let year = calendar_year(&heading)?;
        let meetings = calendar_rows(panel, year)?;
        if meetings.is_empty() {
            return Err(format!("{heading:?} lists no meeting"));
        }
        if years.insert(year, meetings).is_some() {
            return Err(format!("{year} is listed twice"));
        }
        rest = &rest[panel_end..];
    }
    if years.is_empty() {
        return Err("it lists no year's meetings".to_owned());
    }
    let mut all: Vec<&mut FomcMeeting> = years.values_mut().flatten().collect();
    all.sort_by_key(|meeting| meeting.first_day);
    mark_tentative(all);
    for meetings in years.values_mut() {
        meetings.sort_by_key(|meeting| meeting.first_day);
    }
    Ok(years)
}

/// The year a calendar panel's heading names: `2026 FOMC Meetings`.
fn calendar_year(heading: &str) -> Result<i16, String> {
    heading
        .strip_suffix(" FOMC Meetings")
        .and_then(year_number)
        .ok_or_else(|| format!("the heading {heading:?} is not a year's meetings"))
}

/// The meetings in one year's panel of the current calendar.
fn calendar_rows(panel: &str, year: i16) -> Result<Vec<FomcMeeting>, String> {
    const MONTH: &str = "fomc-meeting__month";
    let starts: Vec<usize> = panel.match_indices(MONTH).map(|(at, _)| at).collect();
    let mut meetings = Vec::with_capacity(starts.len());
    for (index, &start) in starts.iter().enumerate() {
        let end = starts.get(index + 1).copied().unwrap_or(panel.len());
        let row = &panel[start..end];
        let month = html::element_text(row, MONTH, "</div>")
            .ok_or_else(|| format!("a {year} meeting's month is not closed"))?;
        let days = html::element_text(row, "fomc-meeting__date", "</div>")
            .ok_or_else(|| format!("the {year} meeting in {month:?} has no dates"))?;
        let words = format!("{month} {days}");
        let mut meeting = meeting_from_words(&words, year)?;
        meeting.statement = calendar_statement(row).map_err(|e| format!("{words:?}: {e}"))?;
        meetings.push(meeting);
    }
    Ok(meetings)
}

/// The policy statement a calendar row links: the `HTML` link under its `Statement:` label.
/// `None` for a row with no such label (a meeting not yet held, or a notation vote that issued
/// none). Other releases a row links, such as a "Statement on Longer-Run Goals", are not it.
fn calendar_statement(row: &str) -> Result<Option<StatementLink>, String> {
    let Some(label) = row.find("Statement:</strong>") else {
        return Ok(None);
    };
    let cell = &row[label..];
    let cell = &cell[..cell.find("</div>").unwrap_or(cell.len())];
    let link = html::links(cell)
        .into_iter()
        .find(|link| link.text == "HTML")
        .ok_or("its Statement: cell has no HTML link")?;
    StatementLink::from_href(&link.href).map(Some)
}

/// The meetings on a page of past meetings, which must all be in `year`, in date order. None is
/// tentative.
///
/// # Errors
/// What did not read, for [`super::FederalReserveError::PageChanged`].
pub(super) fn parse_historical(page: &str, year: i16) -> Result<Vec<FomcMeeting>, String> {
    let mut meetings = Vec::new();
    let mut rest = page;
    while let Some(at) = html::find_tag(rest, "h5") {
        rest = &rest[at..];
        let heading_end = rest
            .find("</h5>")
            .ok_or("a meeting's heading is not closed")?;
        let heading = html::text(&rest[..heading_end]);
        rest = &rest[heading_end..];
        // It ends at the next heading, or at the page's footer before that.
        let next = html::find_tag(rest, "h5").unwrap_or(rest.len());
        let block_end = rest[..next].find("<footer").unwrap_or(next);
        let block = &rest[..block_end];
        let (words, heading_year) = heading
            .rsplit_once(" - ")
            .and_then(|(words, heading_year)| Some((words, year_number(heading_year)?)))
            .ok_or_else(|| format!("the heading {heading:?} does not end with its year"))?;
        if heading_year != year {
            return Err(format!("the heading {heading:?} is not in {year}"));
        }
        let mut meeting = meeting_from_words(words, year)?;
        let links = html::links(block);
        let mut statements = links.iter().filter(|link| link.text == "Statement");
        meeting.statement = statements
            .next()
            .map(|link| StatementLink::from_href(&link.href))
            .transpose()
            .map_err(|e| format!("{heading:?}: {e}"))?;
        if statements.next().is_some() {
            return Err(format!("{heading:?} links two statements"));
        }
        // The pages of past years mark projections by linking them, not with a `*`.
        meeting.projections |= links
            .iter()
            .any(|link| link.text.to_ascii_lowercase().contains("projection"));
        meetings.push(meeting);
        rest = &rest[block_end..];
    }
    if meetings.is_empty() {
        return Err(format!("it lists no meeting in {year}"));
    }
    meetings.sort_by_key(|meeting| meeting.first_day);
    Ok(meetings)
}

/// Marks the scheduled meetings that are tentative, given every meeting of a page in date order.
///
/// The Board's rule: "Each meeting date is tentative until confirmed at the meeting immediately
/// preceding it." Read from the page alone, with no clock: a scheduled meeting with no statement
/// is tentative unless the scheduled meeting before it has its statement posted, which shows that
/// meeting was held. The first scheduled meeting on a page, with none before it to confirm it, is
/// tentative if it has no statement.
fn mark_tentative<'a>(meetings: impl IntoIterator<Item = &'a mut FomcMeeting>) {
    let mut previous_held: Option<bool> = None;
    for meeting in meetings {
        if meeting.kind != FomcMeetingKind::Scheduled {
            continue;
        }
        let held = meeting.statement.is_some();
        meeting.tentative = !held && previous_held != Some(true);
        previous_held = Some(held);
    }
}

/// A meeting from its words: the month, the days, then the kind, as both templates write them.
/// A `*` after the days marks projections. Its statement is left for the caller to read.
fn meeting_from_words(words: &str, year: i16) -> Result<FomcMeeting, String> {
    let quoted = || format!("{words:?}");
    let mut tokens = words.split_whitespace();
    let month = tokens
        .next()
        .ok_or_else(|| format!("a {year} meeting has no month"))?;
    let days = tokens
        .next()
        .ok_or_else(|| format!("{} has no days", quoted()))?;
    let mut tokens: Vec<&str> = tokens.collect();
    let (first_month, second_month) = match month.split_once('/') {
        Some((first, second)) => (month_number(first), Some(month_number(second))),
        None => (month_number(month), None),
    };
    let first_month = first_month.ok_or_else(|| format!("{}: no month {month:?}", quoted()))?;
    let second_month = second_month
        .map(|second| second.ok_or_else(|| format!("{}: no month {month:?}", quoted())))
        .transpose()?;
    let (days, starred) = match days.strip_suffix('*') {
        Some(days) => (days, true),
        None => (days, false),
    };
    // `31-August 1`: the second month is written within the days.
    let (days, end_month) = match days.split_once('-') {
        Some((first, written)) if written.chars().all(|c| c.is_ascii_alphabetic()) => {
            let end_month = month_number(written)
                .ok_or_else(|| format!("{}: no month {written:?}", quoted()))?;
            let end_day = if tokens.is_empty() {
                ""
            } else {
                tokens.remove(0)
            };
            (format!("{first}-{end_day}"), Some(end_month))
        }
        _ => (days.to_owned(), None),
    };
    let (first_day, last_day) = match days.split_once('-') {
        Some((first, last)) => (day_number(first), Some(day_number(last))),
        None => (day_number(&days), None),
    };
    let first_day = first_day.ok_or_else(|| format!("{}: no day in {days:?}", quoted()))?;
    let last_day = last_day
        .map(|last| last.ok_or_else(|| format!("{}: no day in {days:?}", quoted())))
        .transpose()?;
    let start = date_in(year, first_month, first_day).ok_or_else(quoted)?;
    let end = match last_day {
        None if second_month.is_some() || end_month.is_some() => {
            return Err(format!("{} names two months but one day", quoted()));
        }
        None => start,
        Some(last_day) => {
            let last_month = end_month.or(second_month).unwrap_or(first_month);
            let last_year = if last_month < first_month {
                year.checked_add(1).ok_or_else(quoted)?
            } else {
                year
            };
            date_in(last_year, last_month, last_day).ok_or_else(quoted)?
        }
    };
    if end <= start && last_day.is_some() {
        return Err(format!("{} does not end after it starts", quoted()));
    }
    let kind = meeting_kind(&tokens.join(" "))
        .ok_or_else(|| format!("{}: not a kind of meeting this reads", quoted()))?;
    Ok(FomcMeeting {
        first_day: start,
        last_day: end,
        kind,
        projections: starred,
        tentative: false,
        statement: None,
    })
}

/// The kind of meeting the words after its days name. `None` for words this does not know.
fn meeting_kind(words: &str) -> Option<FomcMeetingKind> {
    let words = words.to_ascii_lowercase();
    let words = words
        .strip_suffix("meeting")
        .map_or(words.as_str(), str::trim_end);
    match words {
        "" => Some(FomcMeetingKind::Scheduled),
        "conference call" => Some(FomcMeetingKind::ConferenceCall),
        "(unscheduled)" => Some(FomcMeetingKind::Unscheduled),
        "(cancelled)" | "(canceled)" => Some(FomcMeetingKind::Cancelled),
        "(notation vote)" => Some(FomcMeetingKind::NotationVote),
        _ => None,
    }
}

/// A month by its English name, whole or cut to three letters or more (`Apr`, `Sept`).
pub(super) fn month_number(name: &str) -> Option<i8> {
    const MONTHS: [&str; 12] = [
        "january",
        "february",
        "march",
        "april",
        "may",
        "june",
        "july",
        "august",
        "september",
        "october",
        "november",
        "december",
    ];
    if name.len() < 3 {
        return None;
    }
    let name = name.to_ascii_lowercase();
    MONTHS
        .iter()
        .position(|month| month.starts_with(&name))
        .and_then(|index| i8::try_from(index + 1).ok())
}

/// A day of the month written as one or two digits.
fn day_number(text: &str) -> Option<i8> {
    parse_digits(text, 1..=2)
}

/// A year written as four digits.
fn year_number(text: &str) -> Option<i16> {
    parse_digits(text, 4..=4)
}

/// The number `text` writes in ASCII digits alone, as many as `lengths` allows: no sign (which
/// [`str::parse`] would take), no space.
pub(super) fn parse_digits<T: std::str::FromStr>(
    text: &str,
    lengths: std::ops::RangeInclusive<usize>,
) -> Option<T> {
    if !lengths.contains(&text.len()) || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// The date, if it exists.
fn date_in(year: i16, month: i8, day: i8) -> Option<Date> {
    Date::new(year, month, day).ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Tests should panic on unexpected values.
mod tests {
    use super::*;
    use jiff::civil::date;

    const CALENDAR: &str =
        include_str!("../../../tests/fixtures/federal_reserve/fomccalendars.htm");
    const HISTORICAL_2010: &str =
        include_str!("../../../tests/fixtures/federal_reserve/fomchistorical2010.htm");
    const HISTORICAL_2012: &str =
        include_str!("../../../tests/fixtures/federal_reserve/fomchistorical2012.htm");
    const HISTORICAL_2014: &str =
        include_str!("../../../tests/fixtures/federal_reserve/fomchistorical2014.htm");
    const HISTORICAL_2020: &str =
        include_str!("../../../tests/fixtures/federal_reserve/fomchistorical2020.htm");

    fn meeting(words: &str, year: i16) -> FomcMeeting {
        meeting_from_words(words, year).unwrap()
    }

    fn link(path: &str) -> Option<StatementLink> {
        Some(StatementLink::new(path).unwrap())
    }

    #[test]
    fn a_meetings_words_give_its_dates_kind_and_projections() {
        let january = meeting("January 27-28", 2026);
        assert_eq!(january.first_day, date(2026, 1, 27));
        assert_eq!(january.last_day, date(2026, 1, 28));
        assert_eq!(january.kind, FomcMeetingKind::Scheduled);
        assert!(!january.projections);

        let march = meeting("March 17-18*", 2026);
        assert!(march.projections);
        assert_eq!(march.last_day, date(2026, 3, 18));

        // Spanning two months, in each way the pages write it.
        for words in ["Apr/May 30-1", "April/May 30-1 Meeting"] {
            let span = meeting(words, 2024);
            assert_eq!(
                (span.first_day, span.last_day),
                (date(2024, 4, 30), date(2024, 5, 1)),
                "{words}"
            );
        }
        let summer = meeting("July 31-August 1 Meeting", 2012);
        assert_eq!(
            (summer.first_day, summer.last_day),
            (date(2012, 7, 31), date(2012, 8, 1))
        );
        // Over a new year: the end is in the next one.
        let winter = meeting("Dec/Jan 31-1", 2030);
        assert_eq!(winter.last_day, date(2031, 1, 1));

        let one_day = meeting("March 16 Meeting", 2010);
        assert_eq!(one_day.first_day, one_day.last_day);
        assert_eq!(
            meeting("May 9 Conference Call", 2010).kind,
            FomcMeetingKind::ConferenceCall
        );
        assert_eq!(
            meeting("October 4 (unscheduled)", 2019).kind,
            FomcMeetingKind::Unscheduled
        );
        assert_eq!(
            meeting("March 2 (unscheduled) Meeting", 2020).kind,
            FomcMeetingKind::Unscheduled
        );
        assert_eq!(
            meeting("March 17-18 (cancelled) Meeting", 2020).kind,
            FomcMeetingKind::Cancelled
        );
        assert_eq!(
            meeting("August 22 (notation vote)", 2025).kind,
            FomcMeetingKind::NotationVote
        );
    }

    #[test]
    fn words_that_do_not_read_are_refused_naming_them() {
        for words in [
            "",
            "January",
            "Smarch 1-2",
            "Ju 1",
            "January 32",
            "January 1-x",
            "February 30-31",
            "January 28-27",
            "January 5-5",
            "Apr/May 30",
            "Apr/Mayday 30-1",
            "January 27-28 (postponed)",
            "January 27-28 Retreat",
            "July 31-Augustus 1",
        ] {
            let refused = meeting_from_words(words, 2026);
            assert!(refused.is_err(), "{words:?} read as {refused:?}");
        }
        let error = meeting_from_words("January 27-28 (postponed)", 2026).unwrap_err();
        assert!(error.contains("(postponed)"), "{error}");
    }

    #[test]
    fn months_read_by_name_or_a_cut_of_three_letters_or_more() {
        assert_eq!(month_number("January"), Some(1));
        assert_eq!(month_number("jan"), Some(1));
        assert_eq!(month_number("Sept"), Some(9));
        assert_eq!(month_number("DECEMBER"), Some(12));
        assert_eq!(month_number("Ma"), None);
        assert_eq!(month_number("Mayo"), None);
        assert_eq!(month_number(""), None);
    }

    #[test]
    fn the_calendar_reads_every_year_with_statements_projections_and_kinds() {
        let years = parse_calendar(CALENDAR).unwrap();
        assert_eq!(
            years.keys().copied().collect::<Vec<_>>(),
            [2021, 2022, 2023, 2024, 2025, 2026, 2027]
        );
        assert!(years.values().all(|meetings| meetings.len() >= 8));

        let january = &years[&2026][0];
        assert_eq!(january.first_day, date(2026, 1, 27));
        assert_eq!(
            january.statement,
            link("/newsevents/pressreleases/monetary20260128a.htm")
        );
        assert!(!january.projections);
        assert!(years[&2026][1].projections);

        // A notation vote linking only a statement on the Committee's longer-run goals: no
        // policy statement.
        let vote = years[&2025]
            .iter()
            .find(|meeting| meeting.kind == FomcMeetingKind::NotationVote)
            .unwrap();
        assert_eq!(vote.first_day, date(2025, 8, 22));
        assert_eq!(vote.statement, None);

        let span = &years[&2023][0];
        assert_eq!(
            (span.first_day, span.last_day),
            (date(2023, 1, 31), date(2023, 2, 1))
        );
        for meetings in years.values() {
            assert!(meetings.windows(2).all(|w| w[0].first_day < w[1].first_day));
        }
    }

    #[test]
    fn on_the_calendar_only_meetings_after_the_next_to_be_held_are_tentative() {
        let years = parse_calendar(CALENDAR).unwrap();
        // December 2026's statement is posted, so January 2027 is confirmed; every 2027 meeting
        // after it waits on the one before.
        assert!(years[&2026].iter().all(|meeting| !meeting.tentative));
        let next = &years[&2027];
        assert!(next.iter().all(|meeting| meeting.statement.is_none()));
        assert!(!next[0].tentative);
        assert!(next[1..].iter().all(|meeting| meeting.tentative));
        assert!(years[&2021].iter().all(|meeting| !meeting.tentative));
    }

    #[test]
    fn a_page_of_past_meetings_reads_conference_calls_and_old_statement_links() {
        let meetings = parse_historical(HISTORICAL_2010, 2010).unwrap();
        assert_eq!(meetings.len(), 10);
        let first = &meetings[0];
        assert_eq!(
            (first.first_day, first.last_day),
            (date(2010, 1, 26), date(2010, 1, 27))
        );
        // The old scheme's link is read as the page it moved to.
        assert_eq!(
            first.statement,
            link("/newsevents/pressreleases/monetary20100127a.htm")
        );
        assert!(first.projections);
        assert!(!meetings[1].projections);
        let calls: Vec<_> = meetings
            .iter()
            .filter(|meeting| meeting.kind == FomcMeetingKind::ConferenceCall)
            .collect();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].statement.is_some());
        // October's call issued none.
        assert_eq!(calls[1].first_day, date(2010, 10, 15));
        assert_eq!(calls[1].statement, None);
        assert!(meetings.iter().all(|meeting| !meeting.tentative));
    }

    #[test]
    fn a_page_of_past_meetings_reads_spans_spacing_and_every_kind() {
        let twelve = parse_historical(HISTORICAL_2012, 2012).unwrap();
        assert!(
            twelve
                .iter()
                .any(|meeting| meeting.last_day == date(2012, 8, 1))
        );

        let fourteen = parse_historical(HISTORICAL_2014, 2014).unwrap();
        let unscheduled = fourteen
            .iter()
            .find(|meeting| meeting.kind == FomcMeetingKind::Unscheduled)
            .unwrap();
        assert_eq!(unscheduled.first_day, date(2014, 3, 4));
        assert_eq!(unscheduled.statement, None);

        let twenty = parse_historical(HISTORICAL_2020, 2020).unwrap();
        let kinds: Vec<FomcMeetingKind> = twenty.iter().map(|meeting| meeting.kind).collect();
        use FomcMeetingKind::*;
        assert_eq!(
            kinds,
            [
                Scheduled,
                Unscheduled,
                Unscheduled,
                Cancelled,
                NotationVote,
                NotationVote,
                NotationVote,
                Scheduled,
                Scheduled,
                Scheduled,
                NotationVote,
                Scheduled,
                Scheduled,
                Scheduled
            ]
        );
        // March 2's statement went out on the 3rd: the link is the page's, not built from the
        // date.
        assert_eq!(
            twenty[1].statement,
            link("/newsevents/pressreleases/monetary20200303a.htm")
        );
        // A notation vote's press release is not a policy statement; March 23's is.
        assert_eq!(twenty[4].statement, None);
        assert_eq!(
            twenty[5].statement,
            link("/newsevents/pressreleases/monetary20200323a.htm")
        );
        assert_eq!(twenty[3].statement, None);
        let projected: Vec<Date> = twenty
            .iter()
            .filter(|meeting| meeting.projections)
            .map(|meeting| meeting.last_day)
            .collect();
        assert_eq!(
            projected,
            [date(2020, 6, 10), date(2020, 9, 16), date(2020, 12, 16)]
        );
    }

    #[test]
    fn a_page_that_does_not_read_is_refused() {
        // The wrong year's page.
        let error = parse_historical(HISTORICAL_2010, 2011).unwrap_err();
        assert!(error.contains("2011"), "{error}");
        assert!(parse_historical("<html></html>", 2010).is_err());
        assert!(parse_historical("<h5>FOMC Search</h5>", 2010).is_err());
        assert!(parse_historical("<h5>January 26-27 Meeting - 2010", 2010).is_err());
        let two = "<h5>March 16 Meeting - 2010</h5><a href=\"/a.htm\">Statement</a>\
                   <a href=\"/b.htm\">Statement</a>";
        assert!(parse_historical(two, 2010).is_err());

        assert!(parse_calendar("<html></html>").is_err());
        assert!(parse_calendar("<h4>FOMC Search</h4>").is_err());
        assert!(parse_calendar("<h4>2026 FOMC Meetings</h4><p>none</p>").is_err());
        let row = |year| {
            format!(
                "<h4>{year} FOMC Meetings</h4><div class=\"fomc-meeting__month\"><strong>March\
                 </strong></div><div class=\"fomc-meeting__date\">17-18</div>"
            )
        };
        assert!(parse_calendar(&row(2026)).is_ok());
        assert!(parse_calendar(&(row(2026) + &row(2026))).is_err());
        // A Statement: cell with a PDF and no HTML link.
        let no_html = row(2026).replacen(
            "17-18</div>",
            "17-18</div><div><strong>Statement:</strong><a href=\"/x.pdf\">PDF</a></div>",
            1,
        );
        assert!(parse_calendar(&no_html).is_err());
    }

    #[test]
    fn tentative_needs_the_scheduled_meeting_before_held() {
        let scheduled = |statement: bool| FomcMeeting {
            statement: statement
                .then(|| StatementLink::new("/newsevents/pressreleases/m.htm").unwrap()),
            ..meeting("January 27-28", 2026)
        };
        let mut meetings = [
            scheduled(false),
            scheduled(true),
            FomcMeeting {
                kind: FomcMeetingKind::Unscheduled,
                ..scheduled(false)
            },
            scheduled(false),
            scheduled(false),
        ];
        mark_tentative(meetings.iter_mut());
        let tentative: Vec<bool> = meetings.iter().map(|meeting| meeting.tentative).collect();
        // The first, with nothing before it to confirm it; then confirmed by a held one (an
        // unscheduled meeting between confirms nothing); then waiting on one not yet held.
        assert_eq!(tentative, [true, false, false, false, true]);
    }

    #[test]
    fn days_and_years_are_digits_alone() {
        assert_eq!(day_number("7"), Some(7));
        assert_eq!(day_number("31"), Some(31));
        for day in ["", "123", "+1", " 1", "1a"] {
            assert_eq!(day_number(day), None, "{day:?}");
        }
        assert_eq!(year_number("2026"), Some(2026));
        for year in ["", "202", "20265", "+202", "-202"] {
            assert_eq!(year_number(year), None, "{year:?}");
        }
    }
}
