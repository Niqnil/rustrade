//! Reading a policy statement's release from its press release page.
//!
//! The page gives its date (`<p class="article__time">January 27, 2010</p>`) and a release line
//! (`<p class="releaseTime">For release at 2:00 p.m. EST`, or `For immediate release`, which
//! states no time). The line is not closed, so its text runs to the next tag.

use super::{StatementRelease, html, meetings::month_number};
use jiff::{
    Timestamp,
    civil::Date,
    tz::{Offset, TimeZone},
};
use rustrade_instrument::zone;

/// The release a press release page states.
///
/// # Errors
/// What did not read, for [`super::FederalReserveError::PageChanged`].
pub(super) fn parse_release(page: &str) -> Result<StatementRelease, String> {
    let date_text = html::element_text(page, "class=\"article__time\"", "</p>")
        .ok_or("it has no release date")?;
    let date =
        release_date(&date_text).ok_or_else(|| format!("its date {date_text:?} does not read"))?;
    let line_at = page
        .find("class=\"releaseTime\"")
        .ok_or("it has no release line")?;
    let line = &page[line_at..];
    let line = line.find('>').map_or("", |start| &line[start + 1..]);
    let line = html::collapse(&line[..line.find('<').unwrap_or(line.len())]);
    let released_at = release_instant(date, &line)?;
    Ok(StatementRelease { date, released_at })
}

/// A date written `January 27, 2010`.
fn release_date(text: &str) -> Option<Date> {
    let (month, rest) = text.split_once(' ')?;
    let (day, year) = rest.split_once(", ")?;
    if day.is_empty() || day.len() > 2 || year.len() != 4 {
        return None;
    }
    Date::new(year.parse().ok()?, month_number(month)?, day.parse().ok()?).ok()
}

/// The instant a release line states on `date`: `None` for "For immediate release", which
/// states no time.
///
/// The line names the zone, `EST` or `EDT`; an abbreviation New York was not on at that time is
/// refused rather than trusted or corrected.
fn release_instant(date: Date, line: &str) -> Result<Option<Timestamp>, String> {
    if line == "For immediate release" {
        return Ok(None);
    }
    let unread = || format!("the release line {line:?} does not read");
    let rest = line.strip_prefix("For release at ").ok_or_else(unread)?;
    let mut words = rest.split(' ');
    let (Some(clock), Some(half), Some(abbreviation), None) =
        (words.next(), words.next(), words.next(), words.next())
    else {
        return Err(unread());
    };
    let (hour, minute) = clock.split_once(':').ok_or_else(unread)?;
    let hour: i8 = parse_digits(hour, 1..=2).ok_or_else(unread)?;
    let minute: i8 = parse_digits(minute, 2..=2).ok_or_else(unread)?;
    if !(1..=12).contains(&hour) || minute > 59 {
        return Err(unread());
    }
    let hour = match half {
        "a.m." => hour % 12,
        "p.m." => hour % 12 + 12,
        _ => return Err(unread()),
    };
    let offset = match abbreviation {
        "EST" => Offset::constant(-5),
        "EDT" => Offset::constant(-4),
        _ => return Err(unread()),
    };
    let instant = TimeZone::fixed(offset)
        .to_timestamp(date.at(hour, minute, 0, 0))
        .map_err(|e| format!("{line:?} on {date}: {e}"))?;
    let new_york = zone::new_york().to_offset(instant);
    if new_york != offset {
        return Err(format!(
            "{line:?} on {date} says {abbreviation}, but New York was at {new_york}"
        ));
    }
    Ok(Some(instant))
}

/// `text` as a number, if it is between `lengths` ASCII digits long.
fn parse_digits(text: &str, lengths: std::ops::RangeInclusive<usize>) -> Option<i8> {
    if !lengths.contains(&text.len()) || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Tests should panic on unexpected values.
mod tests {
    use super::*;
    use jiff::{SignedDuration, civil::date};

    /// How far a release's instant may be from the noon of its date in New York: within half a
    /// day, give or take a clock change.
    const WITHIN_ITS_DATE: SignedDuration = SignedDuration::from_hours(13);

    const IMMEDIATE: &str =
        include_str!("../../../tests/fixtures/federal_reserve/monetary20100127a.htm");
    const TIMED_BEFORE_2016: &str =
        include_str!("../../../tests/fixtures/federal_reserve/monetary20100509a.htm");
    const DAYLIGHT: &str =
        include_str!("../../../tests/fixtures/federal_reserve/monetary20200315a.htm");
    const STANDARD: &str =
        include_str!("../../../tests/fixtures/federal_reserve/monetary20261209a.htm");

    fn utc(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    #[test]
    fn a_press_release_gives_its_date_and_any_time_it_states() {
        let immediate = parse_release(IMMEDIATE).unwrap();
        assert_eq!(immediate.date, date(2010, 1, 27));
        assert_eq!(immediate.released_at, None);

        let call = parse_release(TIMED_BEFORE_2016).unwrap();
        assert_eq!(call.date, date(2010, 5, 9));
        assert_eq!(call.released_at, Some(utc("2010-05-10T01:15:00Z")));

        let daylight = parse_release(DAYLIGHT).unwrap();
        assert_eq!(daylight.released_at, Some(utc("2020-03-15T21:00:00Z")));

        let standard = parse_release(STANDARD).unwrap();
        assert_eq!(standard.date, date(2026, 12, 9));
        assert_eq!(standard.released_at, Some(utc("2026-12-09T19:00:00Z")));

        for release in [call, daylight, standard] {
            let noon = zone::new_york()
                .to_timestamp(release.date.at(12, 0, 0, 0))
                .unwrap();
            let gap = release.released_at.unwrap().duration_since(noon).abs();
            assert!(gap < WITHIN_ITS_DATE, "{release:?}");
        }
    }

    #[test]
    fn release_lines_read_both_halves_of_the_day() {
        let day = date(2020, 3, 3);
        assert_eq!(
            release_instant(day, "For release at 10:00 a.m. EST"),
            Ok(Some(utc("2020-03-03T15:00:00Z")))
        );
        assert_eq!(
            release_instant(day, "For release at 12:30 p.m. EST"),
            Ok(Some(utc("2020-03-03T17:30:00Z")))
        );
        assert_eq!(
            release_instant(day, "For release at 12:05 a.m. EST"),
            Ok(Some(utc("2020-03-03T05:05:00Z")))
        );
        assert_eq!(
            release_instant(day, "For release at 2:00 p.m. EST"),
            Ok(Some(utc("2020-03-03T19:00:00Z")))
        );
    }

    #[test]
    fn a_release_line_that_does_not_read_is_refused_naming_it() {
        let winter = date(2026, 12, 9);
        for line in [
            "",
            "For release at",
            "For release at 2:00 p.m.",
            "For release at 2:00 p.m. EST today",
            "For release at 2:00 pm EST",
            "For release at 2 p.m. EST",
            "For release at 2:0 p.m. EST",
            "For release at 13:00 p.m. EST",
            "For release at 0:30 a.m. EST",
            "For release at 2:60 p.m. EST",
            "For release at 2:00 p.m. ET",
            "For release at +2:00 p.m. EST",
            "Embargoed until 2:00 p.m. EST",
        ] {
            let refused = release_instant(winter, line);
            assert!(refused.is_err(), "{line:?} read as {refused:?}");
        }
        // The wrong half of the year's abbreviation.
        let error = release_instant(winter, "For release at 2:00 p.m. EDT").unwrap_err();
        assert!(error.contains("EDT"), "{error}");
        assert!(release_instant(date(2020, 7, 29), "For release at 2:00 p.m. EST").is_err());
    }

    #[test]
    fn a_page_without_its_date_or_release_line_is_refused() {
        assert!(parse_release("<html></html>").is_err());
        let no_line = r#"<p class="article__time">January 27, 2010</p>"#;
        assert!(parse_release(no_line).is_err());
        let bad_date = IMMEDIATE.replace("January 27, 2010", "Smarch 27, 2010");
        assert!(parse_release(&bad_date).is_err());
        for text in [
            "January 27 2010",
            "January 127, 2010",
            "January 27, 10",
            "February 30, 2010",
        ] {
            assert_eq!(release_date(text), None, "{text}");
        }
        assert_eq!(release_date("January 7, 2010"), Some(date(2010, 1, 7)));
    }
}
