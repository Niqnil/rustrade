//! A company's filing index from EDGAR's submissions API, and the rules that find its earnings
//! releases in it.

use super::error::SecEdgarError;
use jiff::{Timestamp, civil::Date};
use serde::Deserialize;
use std::collections::BTreeMap;

/// The quarterly and annual reports whose period end dates a release (transition-period reports
/// included). Amendments (`/A`) are left out: they repeat a period already filed, later.
const PERIODIC_FORMS: [&str; 4] = ["10-Q", "10-K", "10-QT", "10-KT"];

/// A foreign private issuer's annual and current reports, with or without `/A`.
const FOREIGN_FORMS: [&str; 3] = ["20-F", "40-F", "6-K"];

/// Item 2.02 of Form 8-K, "Results of Operations and Financial Condition".
const RESULTS_ITEM: &str = "2.02";

/// Quarterly and annual reports on forms SEC has retired, such as small-business filers' (to 2009).
const LEGACY_PERIODIC_FORMS: [&str; 5] = ["10-KSB", "10-QSB", "10-KSB40", "10-K405", "10-KT405"];

/// The notices a successor registrant files when it takes over its predecessor's registration,
/// as a new holding company does: under Exchange Act Rule 12b-2 (8-K12B) or 12g-3 (8-K12G3).
const SUCCESSION_FORMS: [&str; 2] = ["8-K12B", "8-K12G3"];

/// The submissions document of one company (`/submissions/CIK##########.json`), reduced to what
/// this integration reads.
#[derive(Debug, Deserialize)]
pub(crate) struct Submissions {
    pub(crate) filings: SubmissionFilings,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SubmissionFilings {
    /// At least the last year's filings, or the last 1,000 if more.
    pub(crate) recent: Columns,
    /// The pages holding older filings, each the same columns at its top level.
    #[serde(default)]
    pub(crate) files: Vec<PageRef>,
}

/// One page of older filings and the filing dates it covers.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PageRef {
    pub(crate) name: String,
    pub(crate) filing_to: Date,
}

/// A filing index in EDGAR's columnar form: one array per field, one entry per filing.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Columns {
    accession_number: Vec<String>,
    filing_date: Vec<String>,
    report_date: Vec<String>,
    acceptance_date_time: Vec<String>,
    form: Vec<String>,
    /// Absent from some older pages; every filing then has no items.
    #[serde(default)]
    items: Vec<String>,
}

/// One filing of a company's index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Filing {
    pub(crate) accession_number: String,
    pub(crate) form: String,
    /// The filing date EDGAR assigned. A filing accepted after 17:30 New York time is dated the
    /// next business day.
    pub(crate) filed: Date,
    /// For a 10-Q or 10-K, the period end. For an 8-K, the date of the earliest event the filing
    /// reports, which is not necessarily its release's date.
    pub(crate) report_date: Option<Date>,
    /// The acceptance time as the index reports it, in UTC (`2026-01-28T21:30:05.000Z`): the same
    /// instant as the filing header's `ACCEPTANCE-DATETIME`, which gives it in New York time. Kept
    /// as text, so a filing whose time cannot be read fails a request only if it is a release the
    /// request returns; [`acceptance`] reads it. Its fixed format orders filings of one day.
    pub(crate) acceptance: String,
    /// The 8-K item numbers, comma-separated (`2.02,9.01`).
    pub(crate) items: String,
}

impl Columns {
    /// The filings, one per index entry.
    pub(crate) fn into_filings(self) -> Result<Vec<Filing>, SecEdgarError> {
        let len = self.accession_number.len();
        let same_len = [
            self.filing_date.len(),
            self.report_date.len(),
            self.acceptance_date_time.len(),
            self.form.len(),
        ]
        .iter()
        .all(|&other| other == len);
        if !same_len || !(self.items.is_empty() || self.items.len() == len) {
            return Err(SecEdgarError::decode(
                "filing index columns have different lengths",
            ));
        }
        let mut items = self.items.into_iter();
        self.accession_number
            .into_iter()
            .zip(self.filing_date)
            .zip(self.report_date)
            .zip(self.acceptance_date_time)
            .zip(self.form)
            .map(
                |((((accession_number, filed), report_date), acceptance), form)| {
                    Ok(Filing {
                        filed: parse_date(&filed)?,
                        report_date: match report_date.trim() {
                            "" => None,
                            text => Some(parse_date(text)?),
                        },
                        items: items.next().unwrap_or_default(),
                        accession_number,
                        acceptance,
                        form,
                    })
                },
            )
            .collect()
    }
}

fn parse_date(text: &str) -> Result<Date, SecEdgarError> {
    Date::strptime("%Y-%m-%d", text.trim())
        .map_err(|e| SecEdgarError::decode(format!("date {text:?}: {e}")))
}

/// A company's earnings releases found in its filing index.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Releases<'a> {
    /// Each paired with the end of the fiscal period it reports, in period order.
    Paired(Vec<(Date, &'a Filing)>),
    /// The company files foreign private issuer reports; see
    /// [`SecEdgarError::ForeignPrivateIssuer`].
    ForeignPrivateIssuer,
}

/// The release of each fiscal period: for a quarterly or annual report with period end P, filed
/// on F, the **latest** 8-K furnishing Item 2.02 that is either
/// - filed after P and no later than F, nor than the next report's period end, or
/// - filed after F, no later than the next report's period end (unbounded while no later report
///   is filed), with a report date, the date of the event it reports, after P and no later
///   than F: a release furnished after the report, as Item 2.02's four business days allow.
///
/// The latest is chosen by filing date, then acceptance, so a release furnished after the report
/// wins over figures furnished before it.
///
/// - **The latest, not the earliest**, because an issuer can furnish other results under Item
///   2.02 after a period ends and before its release: a quarter's production and delivery
///   figures, or preliminary results. The full release comes last, by the time the report is
///   filed.
/// - **No later than the next period end**, so a report filed late cannot claim the next
///   period's release. Among `filings` of registrants whose periods end on different dates, that
///   next period can be another registrant's, and a release filed after it ends is lost to its own
///   period.
/// - **A period whose report is not filed yet has no release here**: until then, nothing in the
///   index says which Item 2.02 filing is its release.
/// - 8-K/A amendments are left out; an amended release keeps its original date.
pub(crate) fn releases(filings: &[Filing]) -> Releases<'_> {
    let mut periods: BTreeMap<Date, Date> = BTreeMap::new();
    for filing in filings {
        if let (true, Some(period_end)) = (
            PERIODIC_FORMS.contains(&filing.form.as_str()),
            filing.report_date,
        ) {
            periods
                .entry(period_end)
                .and_modify(|filed| *filed = (*filed).min(filing.filed))
                .or_insert(filing.filed);
        }
    }
    if periods.is_empty() {
        return if files_foreign_reports(filings) {
            Releases::ForeignPrivateIssuer
        } else {
            Releases::Paired(Vec::new())
        };
    }

    let results: Vec<&Filing> = filings
        .iter()
        .filter(|f| f.form == "8-K" && f.items.split(',').any(|i| i.trim() == RESULTS_ITEM))
        .collect();
    let periods: Vec<(Date, Date)> = periods.into_iter().collect();
    let paired = periods
        .iter()
        .enumerate()
        .filter_map(|(index, &(period_end, report_filed))| {
            let next_end = periods.get(index + 1).map(|&(next_end, _)| next_end);
            let last = next_end.map_or(report_filed, |next_end| report_filed.min(next_end));
            let reports_before_the_report = |date: Date| date > period_end && date <= report_filed;
            results
                .iter()
                .copied()
                .filter(|f| {
                    let filed_by_the_report = f.filed > period_end && f.filed <= last;
                    let filed_after_the_report = f.filed > report_filed
                        && next_end.is_none_or(|next_end| f.filed <= next_end)
                        && f.report_date.is_some_and(reports_before_the_report);
                    filed_by_the_report || filed_after_the_report
                })
                .max_by(|a, b| (a.filed, &a.acceptance).cmp(&(b.filed, &b.acceptance)))
                .map(|release| (period_end, release))
        })
        .collect();
    Releases::Paired(paired)
}

/// Whether `filings` hold a foreign private issuer's reports (20-F, 40-F, 6-K, or an amendment).
pub(crate) fn files_foreign_reports(filings: &[Filing]) -> bool {
    filings
        .iter()
        .any(|f| FOREIGN_FORMS.contains(&f.form.trim_end_matches("/A")))
}

/// The filing date of the earliest quarterly or annual report among `filings`: where a company's
/// reporting history in them starts. The small-business and pre-2003 forms count here, though no
/// release is paired with them.
pub(crate) fn first_report_filed<'a>(
    filings: impl IntoIterator<Item = &'a Filing>,
) -> Option<Date> {
    filings
        .into_iter()
        .filter(|f| {
            let form = f.form.as_str();
            PERIODIC_FORMS.contains(&form) || LEGACY_PERIODIC_FORMS.contains(&form)
        })
        .map(|f| f.filed)
        .min()
}

/// The earliest succession notice in `own`, one company's filings, that is filed after `from`
/// with no quarterly or annual report filed before it: `first_report_filed` is the first report
/// among every company read for the same entity.
///
/// Such a notice starts a successor's reporting history, which a range starting before it does
/// not cover. A company that keeps its registration through a reorganisation can file a notice
/// too, but its earlier reports precede it.
pub(crate) fn uncovered_succession(
    own: &[Filing],
    first_report_filed: Option<Date>,
    from: Date,
) -> Option<&Filing> {
    own.iter()
        .filter(|f| SUCCESSION_FORMS.contains(&f.form.as_str()) && f.filed > from)
        .filter(|f| first_report_filed.is_none_or(|first| first >= f.filed))
        .min_by(|a, b| (a.filed, &a.acceptance).cmp(&(b.filed, &b.acceptance)))
}

/// The instant `filing` was accepted, from the index's `acceptanceDateTime`
/// (`2026-01-28T21:30:05.000Z`, UTC).
pub(crate) fn acceptance(filing: &Filing) -> Result<Timestamp, SecEdgarError> {
    filing.acceptance.trim().parse().map_err(|e| {
        SecEdgarError::decode(format!(
            "acceptanceDateTime {:?} of {}: {e}",
            filing.acceptance, filing.accession_number
        ))
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    fn date(text: &str) -> Date {
        Date::strptime("%Y-%m-%d", text).unwrap()
    }

    fn filing(accession: &str, form: &str, filed: &str, report: &str, items: &str) -> Filing {
        Filing {
            accession_number: accession.into(),
            form: form.into(),
            filed: date(filed),
            report_date: (!report.is_empty()).then(|| date(report)),
            acceptance: format!("{filed}T20:00:00.000Z"),
            items: items.into(),
        }
    }

    fn paired(filings: &[Filing]) -> Vec<(Date, &str)> {
        match releases(filings) {
            Releases::Paired(pairs) => pairs
                .into_iter()
                .map(|(end, f)| (end, f.accession_number.as_str()))
                .collect(),
            Releases::ForeignPrivateIssuer => panic!("expected pairs"),
        }
    }

    #[test]
    fn each_report_takes_the_latest_results_8k_since_its_period_end() {
        // A quarter with a production-figures 8-K under Item 2.02 two days after the period end,
        // then the results release, then the 10-Q.
        let filings = [
            filing("q3-10q", "10-Q", "2026-10-22", "2026-09-30", ""),
            filing("q3-results", "8-K", "2026-10-21", "2026-10-21", "2.02,9.01"),
            filing(
                "q3-deliveries",
                "8-K",
                "2026-10-02",
                "2026-10-02",
                "2.02,9.01",
            ),
            filing("q2-10q", "10-Q", "2026-07-23", "2026-06-30", ""),
            filing("q2-results", "8-K", "2026-07-22", "2026-07-22", "2.02,9.01"),
            filing(
                "q2-deliveries",
                "8-K",
                "2026-07-02",
                "2026-07-02",
                "2.02,9.01",
            ),
        ];
        assert_eq!(
            paired(&filings),
            vec![
                (date("2026-06-30"), "q2-results"),
                (date("2026-09-30"), "q3-results"),
            ]
        );
    }

    #[test]
    fn a_release_furnished_after_its_report_is_paired_by_its_report_date() {
        // Two releases whose 8-K was filed the day after the 10-Q, each reporting the release
        // day, the day the 10-Q was filed.
        let filings = [
            filing("q3-10q", "10-Q", "2023-11-08", "2023-09-30", ""),
            filing("q3-results", "8-K", "2023-11-09", "2023-11-08", "2.02,9.01"),
            filing("q4-10k", "10-K", "2024-03-12", "2023-12-31", ""),
            filing("q4-results", "8-K", "2024-03-07", "2024-03-07", "2.02,9.01"),
            filing("q1-10q", "10-Q", "2025-05-08", "2025-03-31", ""),
            filing("q1-results", "8-K", "2025-05-09", "2025-05-08", "2.02,9.01"),
        ];
        assert_eq!(
            paired(&filings),
            vec![
                (date("2023-09-30"), "q3-results"),
                (date("2023-12-31"), "q4-results"),
                (date("2025-03-31"), "q1-results"),
            ]
        );
    }

    #[test]
    fn a_release_furnished_after_its_report_wins_over_figures_furnished_before() {
        let filings = [
            filing("q3-10q", "10-Q", "2026-11-05", "2026-09-30", ""),
            filing("q3-deliveries", "8-K", "2026-10-02", "2026-10-02", "2.02"),
            filing("q3-results", "8-K", "2026-11-06", "2026-11-05", "2.02,9.01"),
        ];
        assert_eq!(paired(&filings), vec![(date("2026-09-30"), "q3-results")]);
    }

    #[test]
    fn an_8k_furnished_after_the_report_needs_a_report_date_within_the_period_window() {
        let filings = [
            filing("q2-10q", "10-Q", "2026-08-05", "2026-06-30", ""),
            // Reports an event after the 10-Q was filed: not this period's release.
            filing("later-event", "8-K", "2026-08-07", "2026-08-06", "2.02"),
            // Reports an event on the period end or earlier.
            filing("on-period-end", "8-K", "2026-08-06", "2026-06-30", "2.02"),
            // No report date.
            filing("no-report-date", "8-K", "2026-08-06", "", "2.02"),
        ];
        assert_eq!(paired(&filings), vec![]);
    }

    #[test]
    fn an_8k_furnished_after_the_report_must_be_filed_by_the_next_period_end() {
        let filings = [
            filing("q2-10q", "10-Q", "2026-08-05", "2026-06-30", ""),
            filing("q3-10q", "10-Q", "2026-11-05", "2026-09-30", ""),
            // Reports Q2's release day, but filed after Q3 ended.
            filing("too-late", "8-K", "2026-10-01", "2026-08-05", "2.02"),
            // Filed on Q3's period end: still Q2's.
            filing("in-time", "8-K", "2026-09-30", "2026-08-04", "2.02"),
            filing("q3-results", "8-K", "2026-10-28", "2026-10-28", "2.02"),
        ];
        assert_eq!(
            paired(&filings),
            vec![
                (date("2026-06-30"), "in-time"),
                (date("2026-09-30"), "q3-results"),
            ]
        );
    }

    #[test]
    fn the_newest_periods_release_furnished_after_its_report_is_paired_however_late() {
        // No later report is filed, so the next period end is not known.
        let filings = [
            filing("q2-10q", "10-Q", "2026-08-05", "2026-06-30", ""),
            filing("q2-results", "8-K", "2026-12-01", "2026-08-05", "2.02"),
        ];
        assert_eq!(paired(&filings), vec![(date("2026-06-30"), "q2-results")]);
    }

    #[test]
    fn a_release_filed_the_same_day_as_its_report_counts() {
        let filings = [
            filing("10k", "10-K", "2026-11-03", "2026-09-26", ""),
            filing("results", "8-K", "2026-11-03", "2026-11-03", "2.02,9.01"),
        ];
        assert_eq!(paired(&filings), vec![(date("2026-09-26"), "results")]);
    }

    #[test]
    fn a_report_filed_after_the_next_period_end_does_not_take_that_periods_release() {
        // Q1's 10-Q filed late, after Q2 has ended and Q2's release is out.
        let filings = [
            filing("q1-10q-late", "10-Q", "2026-07-20", "2026-03-31", ""),
            filing("q1-results", "8-K", "2026-04-28", "2026-04-28", "2.02"),
            filing("q2-results", "8-K", "2026-07-15", "2026-07-15", "2.02"),
            filing("q2-10q", "10-Q", "2026-07-25", "2026-06-30", ""),
        ];
        assert_eq!(
            paired(&filings),
            vec![
                (date("2026-03-31"), "q1-results"),
                (date("2026-06-30"), "q2-results"),
            ]
        );
    }

    #[test]
    fn an_8k_filed_on_the_period_end_day_is_not_that_periods_release() {
        // Results can only follow a period's end; an Item 2.02 filing dated that very day
        // reports something earlier.
        let filings = [
            filing("10q", "10-Q", "2026-08-06", "2026-06-30", ""),
            filing(
                "on-period-end",
                "8-K",
                "2026-06-30",
                "2026-06-30",
                "2.02,9.01",
            ),
        ];
        assert_eq!(paired(&filings), vec![]);
    }

    #[test]
    fn a_period_without_a_filed_report_has_no_release_yet() {
        let filings = [
            filing("q3-results", "8-K", "2026-10-13", "2026-10-13", "2.02,9.01"),
            filing("q2-10q", "10-Q", "2026-08-06", "2026-06-30", ""),
            filing("q2-results", "8-K", "2026-07-14", "2026-07-14", "2.02,9.01"),
        ];
        assert_eq!(paired(&filings), vec![(date("2026-06-30"), "q2-results")]);
    }

    #[test]
    fn only_original_8ks_with_item_2_02_and_original_reports_count() {
        let filings = [
            filing("10q", "10-Q", "2026-08-06", "2026-06-30", ""),
            filing("10q-amended", "10-Q/A", "2026-09-30", "2026-06-30", ""),
            filing(
                "amended-results",
                "8-K/A",
                "2026-07-20",
                "2026-07-14",
                "2.02",
            ),
            filing("other-item", "8-K", "2026-07-30", "2026-07-30", "5.02,9.01"),
            filing("results", "8-K", "2026-07-14", "2026-07-14", "9.01, 2.02"),
            filing("look-alike", "8-K", "2026-07-31", "2026-07-31", "12.02"),
        ];
        assert_eq!(paired(&filings), vec![(date("2026-06-30"), "results")]);
    }

    #[test]
    fn a_period_filed_twice_is_paired_from_its_first_filing() {
        // A transition report and a 10-K for the same period end: the window closes at the first.
        let filings = [
            filing("10kt", "10-KT", "2026-03-01", "2025-12-31", ""),
            filing("10k", "10-K", "2026-04-01", "2025-12-31", ""),
            filing("release", "8-K", "2026-02-10", "2026-02-10", "2.02"),
            filing("after", "8-K", "2026-03-15", "2026-03-15", "2.02"),
        ];
        assert_eq!(paired(&filings), vec![(date("2025-12-31"), "release")]);
    }

    #[test]
    fn same_day_results_8ks_are_ordered_by_acceptance() {
        let mut early = filing("early", "8-K", "2026-07-14", "2026-07-14", "2.02");
        early.acceptance = "2026-07-14T10:30:00.000Z".into();
        let mut late = filing("late", "8-K", "2026-07-14", "2026-07-14", "2.02");
        late.acceptance = "2026-07-14T20:30:00.000Z".into();
        let filings = [
            late,
            early,
            filing("10q", "10-Q", "2026-08-06", "2026-06-30", ""),
        ];
        assert_eq!(paired(&filings), vec![(date("2026-06-30"), "late")]);
    }

    #[test]
    fn a_foreign_private_issuer_is_recognised_and_an_empty_index_is_not_one() {
        let foreign = [
            filing("20f", "20-F", "2026-04-01", "2025-12-31", ""),
            filing("6k", "6-K", "2026-05-01", "", ""),
        ];
        assert_eq!(releases(&foreign), Releases::ForeignPrivateIssuer);
        let amended_only = [filing("6ka", "6-K/A", "2026-05-01", "", "")];
        assert_eq!(releases(&amended_only), Releases::ForeignPrivateIssuer);
        let none = [filing("s1", "S-1", "2026-05-01", "", "")];
        assert_eq!(releases(&none), Releases::Paired(Vec::new()));
    }

    #[test]
    fn columns_decode_into_filings_with_empty_report_dates_and_missing_items() {
        let json = r#"{
            "accessionNumber": ["0000000001-26-000002", "0000000001-26-000001"],
            "filingDate": ["2026-07-14", "2026-05-01"],
            "reportDate": ["2026-07-14", ""],
            "acceptanceDateTime": ["2026-07-14T10:30:38.000Z", "2026-05-01T12:00:00.000Z"],
            "form": ["8-K", "S-8"],
            "items": ["2.02,9.01", ""],
            "size": [1, 2]
        }"#;
        let filings = serde_json::from_str::<Columns>(json)
            .unwrap()
            .into_filings()
            .unwrap();
        assert_eq!(
            filings,
            vec![
                Filing {
                    accession_number: "0000000001-26-000002".into(),
                    form: "8-K".into(),
                    filed: date("2026-07-14"),
                    report_date: Some(date("2026-07-14")),
                    acceptance: "2026-07-14T10:30:38.000Z".into(),
                    items: "2.02,9.01".into(),
                },
                Filing {
                    accession_number: "0000000001-26-000001".into(),
                    form: "S-8".into(),
                    filed: date("2026-05-01"),
                    report_date: None,
                    acceptance: "2026-05-01T12:00:00.000Z".into(),
                    items: String::new(),
                },
            ]
        );

        let no_items = r#"{"accessionNumber": ["a"], "filingDate": ["2001-01-02"],
            "reportDate": [""], "acceptanceDateTime": [""], "form": ["8-K"]}"#;
        let filings = serde_json::from_str::<Columns>(no_items)
            .unwrap()
            .into_filings()
            .unwrap();
        assert_eq!(filings[0].items, "");
    }

    #[test]
    fn columns_of_different_lengths_or_bad_dates_are_refused() {
        let short = r#"{"accessionNumber": ["a", "b"], "filingDate": ["2026-01-02"],
            "reportDate": ["", ""], "acceptanceDateTime": ["", ""], "form": ["8-K", "8-K"]}"#;
        let error = serde_json::from_str::<Columns>(short)
            .unwrap()
            .into_filings()
            .unwrap_err();
        assert!(matches!(error, SecEdgarError::Decode { .. }), "{error:?}");

        let short_items = r#"{"accessionNumber": ["a", "b"], "filingDate": ["2026-01-02", "2026-01-02"],
            "reportDate": ["", ""], "acceptanceDateTime": ["", ""], "form": ["8-K", "8-K"],
            "items": ["2.02"]}"#;
        let error = serde_json::from_str::<Columns>(short_items)
            .unwrap()
            .into_filings()
            .unwrap_err();
        assert!(matches!(error, SecEdgarError::Decode { .. }), "{error:?}");

        let bad_date = r#"{"accessionNumber": ["a"], "filingDate": ["01/02/2026"],
            "reportDate": [""], "acceptanceDateTime": [""], "form": ["8-K"]}"#;
        let error = serde_json::from_str::<Columns>(bad_date)
            .unwrap()
            .into_filings()
            .unwrap_err();
        assert!(matches!(error, SecEdgarError::Decode { .. }), "{error:?}");
    }

    #[test]
    fn the_acceptance_time_is_read_as_an_instant() {
        let accepted = |text: &str| Filing {
            acceptance: text.into(),
            ..filing("0000001234-26-000001", "8-K", "2026-01-28", "", "2.02")
        };
        let at = |text: &str| acceptance(&accepted(text)).unwrap();
        assert_eq!(
            at("2026-01-28T21:30:05.000Z"),
            "2026-01-28T21:30:05Z".parse::<Timestamp>().unwrap()
        );
        // An offset other than `Z` names the same instant.
        assert_eq!(
            at("2026-01-28T16:30:05.000-05:00"),
            at("2026-01-28T21:30:05.000Z")
        );
        // A time with no offset names no instant.
        for bad in [
            "",
            "2026-01-28",
            "2026-01-28T21:30:05.000",
            "20260128163005",
        ] {
            assert!(
                matches!(acceptance(&accepted(bad)), Err(SecEdgarError::Decode { message })
                    if message.contains("0000001234-26-000001")),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn the_first_report_is_the_earliest_quarterly_or_annual_one() {
        let filings = [
            filing("q", "10-Q", "2026-04-24", "2026-03-31", ""),
            filing("k", "10-K", "2026-02-10", "2025-12-31", ""),
            filing("results", "8-K", "2026-01-28", "2026-01-28", "2.02"),
        ];
        assert_eq!(first_report_filed(&filings), Some(date("2026-02-10")));
        assert_eq!(first_report_filed(&filings[2..]), None);
        let small_business = [filing("ksb", "10-KSB", "2008-03-01", "2007-12-31", "")];
        assert_eq!(
            first_report_filed(&small_business),
            Some(date("2008-03-01"))
        );
    }

    #[test]
    fn a_succession_notice_is_uncovered_only_after_the_range_start_and_before_any_report() {
        let notices = [
            filing("later", "8-K12G3", "2026-06-01", "2026-06-01", "3.03"),
            filing("first", "8-K12B", "2026-04-23", "2026-04-23", "3.03"),
            filing("other", "8-K", "2026-03-01", "2026-03-01", "3.03"),
        ];
        let notice = |first_report: Option<&str>, from: &str| {
            uncovered_succession(&notices, first_report.map(date), date(from))
                .map(|f| f.accession_number.as_str())
        };
        // The earliest notice after the range start, with no report or one filed on its day.
        assert_eq!(notice(None, "2026-01-01"), Some("first"));
        assert_eq!(notice(Some("2026-04-23"), "2026-01-01"), Some("first"));
        // A report filed before a notice covers it: the first one stays uncovered while the
        // report falls between the two, and none once the report precedes both.
        assert_eq!(notice(Some("2026-05-01"), "2026-01-01"), Some("first"));
        assert_eq!(notice(Some("2026-04-22"), "2026-01-01"), None);
        // A range starting on the notice's day misses nothing before it.
        assert_eq!(notice(None, "2026-04-23"), Some("later"));
        assert_eq!(notice(None, "2026-06-01"), None);
    }
}

/// Properties of the release pairing over generated filing indices.
#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod properties {
    use super::*;
    use proptest::{collection::vec, option, prelude::*, sample::select};
    use std::collections::BTreeSet;

    /// Days are counted from here.
    fn day(offset: i64) -> Date {
        Date::constant(2024, 1, 1)
            .checked_add(jiff::Span::new().days(offset))
            .unwrap()
    }

    /// Any filing the index can hold: each date unrelated to the others, so that late, early and
    /// same-day filings all occur, over a range short enough that the windows of its periods touch.
    /// Only a periodic report's date is one of a few, so that an index
    /// often holds a period twice, and several filings in one window.
    fn any_filing() -> impl Strategy<Value = Filing> {
        let periodic = (
            select(vec!["10-Q", "10-K", "10-QT", "10-KT", "10-Q/A"]),
            option::weighted(0.9, select(vec![0_i64, 30, 60, 90])),
        );
        let current = (
            select(vec!["8-K", "8-K", "8-K", "8-K/A", "6-K"]),
            option::weighted(0.9, 0_i64..120),
        );
        (
            prop_oneof![periodic, current],
            0_i64..120,
            0_u8..24,
            select(vec!["2.02", "2.02,9.01", "9.01, 2.02", "5.02", "12.02", ""]),
        )
            .prop_map(|((form, report), filed, hour, items)| Filing {
                accession_number: String::new(),
                form: form.into(),
                filed: day(filed),
                report_date: report.map(day),
                acceptance: format!("{}T{hour:02}:00:00.000Z", day(filed)),
                items: items.into(),
            })
    }

    /// A filing index, each filing with an accession number of its own.
    fn any_index() -> impl Strategy<Value = Vec<Filing>> {
        vec(any_filing(), 0..20).prop_map(numbered)
    }

    fn numbered(mut filings: Vec<Filing>) -> Vec<Filing> {
        for (number, filing) in filings.iter_mut().enumerate() {
            filing.accession_number = number.to_string();
        }
        filings
    }

    fn pairs(filings: &[Filing]) -> Vec<(Date, &Filing)> {
        match releases(filings) {
            Releases::Paired(pairs) => pairs,
            Releases::ForeignPrivateIssuer => Vec::new(),
        }
    }

    proptest! {
        // A failure prints its shrunk input, not a seed, and saves no file in the source tree. To
        // keep a case, copy that input into an example test.
        #![proptest_config(ProptestConfig {
            failure_persistence: None,
            cases: 2_000,
            ..ProptestConfig::default()
        })]

        #[test]
        fn a_period_has_at_most_one_release_and_a_release_one_period(index in any_index()) {
            let pairs = pairs(&index);
            prop_assert!(pairs.is_sorted_by(|(a, _), (b, _)| a < b), "{pairs:?}");
            let filings: BTreeSet<_> = pairs.iter().map(|(_, f)| &f.accession_number).collect();
            prop_assert_eq!(filings.len(), pairs.len());
        }

        #[test]
        fn a_release_is_a_results_8k_filed_after_its_period_and_by_the_next(index in any_index()) {
            let periods: BTreeSet<Date> = index
                .iter()
                .filter(|f| ["10-Q", "10-K", "10-QT", "10-KT"].contains(&f.form.as_str()))
                .filter_map(|f| f.report_date)
                .collect();
            for (period_end, release) in pairs(&index) {
                prop_assert!(periods.contains(&period_end));
                prop_assert_eq!(release.form.as_str(), "8-K");
                prop_assert!(release.items.split(',').any(|item| item.trim() == "2.02"));
                prop_assert!(release.filed > period_end);
                let next = periods.range(period_end..).nth(1);
                prop_assert!(next.is_none_or(|next| release.filed <= *next));
            }
        }

        #[test]
        fn the_order_of_the_index_does_not_matter(
            (index, shuffled) in any_index()
                .prop_flat_map(|index| (Just(index.clone()), Just(index).prop_shuffle()))
        ) {
            // Two filings accepted at the same instant are interchangeable.
            let key = |pairs: Vec<(Date, &Filing)>| -> Vec<_> {
                pairs.into_iter().map(|(end, f)| (end, f.filed, f.acceptance.clone())).collect()
            };
            prop_assert_eq!(key(pairs(&index)), key(pairs(&shuffled)));
        }

        // The pairing is not told who filed what, so this also covers a registrant merged with its
        // successor on the same calendar, each quarter filed by one of them. On different calendars
        // a release can be lost: see the test below.
        #[test]
        fn every_quarter_on_one_fiscal_calendar_gets_its_own_release(
            calendar in 0_i64..90, quarters in quarters()
        ) {
            let index = company(calendar, &quarters);
            let expected: Vec<(Date, &Filing)> = index
                .chunks(2)
                .map(|quarter| (quarter[1].report_date.unwrap(), &quarter[0]))
                .collect();
            prop_assert_eq!(pairs(&index), expected);
        }
    }

    /// The limit the module docs state for registrants whose fiscal periods end on different dates.
    #[test]
    fn a_period_ending_before_another_registrants_release_displaces_it() {
        let a = company(0, &[(true, 25, 5)]);
        let b = company(20, &[(true, 40, 5)]);
        assert_eq!(pairs(&a), [(day(0), &a[0])]);
        let merged: Vec<Filing> = a.iter().chain(&b).cloned().collect();
        assert_eq!(pairs(&merged), [(day(20), &b[0])]);
    }

    /// For each quarter: whether the company files for it, the days from the period's end to its
    /// release, and from the release to its report.
    type Quarters = Vec<(bool, i64, i64)>;

    fn quarters() -> impl Strategy<Value = Quarters> {
        vec((any::<bool>(), 10_i64..45, 0_i64..15), 1..5)
    }

    /// The index of a company whose quarters end `calendar` days into each 91-day quarter: the
    /// release and then the report of each quarter it files for.
    fn company(calendar: i64, quarters: &[(bool, i64, i64)]) -> Vec<Filing> {
        let filing = |number: usize, form: &str, filed: i64, report: i64, items: &str| Filing {
            accession_number: format!("{form}-{number}"),
            form: form.into(),
            filed: day(filed),
            report_date: Some(day(report)),
            acceptance: format!("{}T21:00:00.000Z", day(filed)),
            items: items.into(),
        };
        quarters
            .iter()
            .enumerate()
            .filter(|(_, (files, ..))| *files)
            .flat_map(|(number, &(_, release, report))| {
                let end = calendar + 91 * i64::try_from(number).unwrap();
                let released = end + release;
                [
                    filing(number, "8-K", released, released, "2.02,9.01"),
                    filing(number, "10-Q", released + report, end, ""),
                ]
            })
            .collect()
    }
}
