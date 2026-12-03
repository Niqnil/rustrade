//! Treasury's list of published files, and which archive files cover a range of dates.

use super::error::UsTreasuryError;
use jiff::civil::Date;
use serde::Deserialize;
use std::ops::RangeInclusive;
use tracing::warn;

/// The first year of the daily par yield curve series.
pub(crate) const SERIES_START_YEAR: i16 = 1990;

/// The folder Treasury's archive files are in, and the par yield curve files' name parts.
const ARCHIVE_FOLDER: &str = "daily-treasury-rate-archives";
const NAME_PREFIX: &str = "par-yield-curve-rates-";
const NAME_SUFFIX: &str = ".csv";

/// One par yield curve archive file: the years it holds and its path on Treasury's server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Archive {
    /// Its file name, such as `par-yield-curve-rates-1990-1999.csv`.
    pub(crate) name: String,
    /// Its path from the server's root, starting with `/`.
    pub(crate) path: String,
    pub(crate) first_year: i16,
    pub(crate) last_year: i16,
}

/// What the client uses of Treasury's list of published files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Manifest {
    /// The latest date Treasury has published rates for.
    pub(crate) effective_date: Date,
    /// Every par yield curve CSV archive it lists.
    pub(crate) archives: Vec<Archive>,
}

/// An archive chosen to serve some years of a range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cover<'a> {
    pub(crate) archive: &'a Archive,
    /// The years its rows are kept for, ascending.
    pub(crate) years: Vec<i16>,
}

/// The file name the list's errors name.
pub(crate) const MANIFEST_FILE: &str = "manifest.json";

/// Read Treasury's `manifest.json`: its effective date and its par yield curve CSV archives.
///
/// An artifact is taken only if its path is absolute, has no `..`, query or fragment, and ends in
/// `daily-treasury-rate-archives/par-yield-curve-rates-<year>.csv` or `…-<year>-<year>.csv` with
/// the first year no later than the last and fewer than 100 years apart. The list's XML twins,
/// rendered views and current-month file are not archives and are skipped. A list that is not
/// `complete` is used, with a warning.
///
/// # Errors
/// [`UsTreasuryError::ManifestChanged`] if it does not decode, names no effective date, or lists
/// no par yield curve archive.
pub(crate) fn parse(body: &[u8]) -> Result<Manifest, UsTreasuryError> {
    #[derive(Deserialize)]
    struct Raw {
        #[serde(default)]
        complete: Option<bool>,
        effective_date: String,
        artifacts: Vec<RawArtifact>,
    }
    #[derive(Deserialize)]
    struct RawArtifact {
        path: String,
    }
    let raw: Raw = serde_json::from_slice(body)
        .map_err(|e| UsTreasuryError::manifest(format!("{MANIFEST_FILE} does not decode: {e}")))?;
    let effective_date: Date = raw.effective_date.parse().map_err(|e| {
        UsTreasuryError::manifest(format!(
            "{MANIFEST_FILE} effective_date {:?} is not a date: {e}",
            raw.effective_date
        ))
    })?;
    if raw.complete == Some(false) {
        warn!(%effective_date, "Treasury's list of published files says it is not complete");
    }
    let archives: Vec<_> = raw
        .artifacts
        .into_iter()
        .filter_map(|artifact| archive(artifact.path))
        .collect();
    if archives.is_empty() {
        return Err(UsTreasuryError::manifest(format!(
            "{MANIFEST_FILE} lists no par yield curve archive"
        )));
    }
    Ok(Manifest {
        effective_date,
        archives,
    })
}

/// The archive at `path`, if it is a par yield curve CSV archive.
fn archive(path: String) -> Option<Archive> {
    if !path.starts_with('/') || path.contains("..") || path.contains(['?', '#', '\\']) {
        return None;
    }
    let (folder_path, name) = path.rsplit_once('/')?;
    if folder_path.rsplit('/').next()? != ARCHIVE_FOLDER {
        return None;
    }
    let years = name.strip_prefix(NAME_PREFIX)?.strip_suffix(NAME_SUFFIX)?;
    let (first, last) = match years.split_once('-') {
        Some((first, last)) => (year(first)?, year(last)?),
        None => {
            let year = year(years)?;
            (year, year)
        }
    };
    if first > last || last - first >= 100 {
        return None;
    }
    Some(Archive {
        name: name.to_owned(),
        path,
        first_year: first,
        last_year: last,
    })
}

/// A four-digit year.
fn year(text: &str) -> Option<i16> {
    if text.len() == 4 && text.bytes().all(|b| b.is_ascii_digit()) {
        text.parse().ok()
    } else {
        None
    }
}

/// The archives that serve `dates`, each with the years it is kept for.
///
/// Archives come in the order of the first year each serves, and each one's years ascend. One
/// archive can serve years on both sides of a narrower one, so the archives' rows taken in this
/// order are not in date order: the caller sorts them.
///
/// Each year from 1990 (when the series starts) to the manifest's effective date is served by the
/// narrowest archive holding it, so a file spanning decades is never fetched for a year a shorter
/// one holds; equally narrow archives are told apart by path. Years before 1990 or after the
/// effective date have no archive and no rows. Each year is kept from one archive only, so archives
/// that overlap never give a date twice.
///
/// # Errors
/// [`UsTreasuryError::ManifestChanged`] if a year the series should have has no archive.
pub(crate) fn plan_cover<'a>(
    manifest: &'a Manifest,
    dates: &RangeInclusive<Date>,
) -> Result<Vec<Cover<'a>>, UsTreasuryError> {
    let first = dates.start().year().max(SERIES_START_YEAR);
    let last = dates.end().year().min(manifest.effective_date.year());
    let mut covers: Vec<Cover<'a>> = Vec::new();
    for year in first..=last {
        let archive = manifest
            .archives
            .iter()
            .filter(|archive| archive.first_year <= year && year <= archive.last_year)
            .min_by(|a, b| {
                (a.last_year - a.first_year, &a.path).cmp(&(b.last_year - b.first_year, &b.path))
            })
            .ok_or_else(|| {
                UsTreasuryError::manifest(format!(
                    "{MANIFEST_FILE} lists no par yield curve archive for {year}"
                ))
            })?;
        match covers.iter_mut().find(|cover| cover.archive == archive) {
            Some(cover) => cover.years.push(year),
            None => covers.push(Cover {
                archive,
                years: vec![year],
            }),
        }
    }
    Ok(covers)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;

    const DIR: &str =
        "/resource-center/data-chart-center/interest-rates/daily-treasury-rate-archives";

    fn manifest_json(effective: &str, names: &[&str]) -> String {
        let artifacts: Vec<_> = names
            .iter()
            .map(|name| {
                // A name with a `/` is a path as given; a bare name is in the archive folder.
                let path = if name.contains('/') {
                    (*name).to_owned()
                } else {
                    format!("{DIR}/{name}")
                };
                serde_json::json!({ "path": path, "bytes": 1 })
            })
            .collect();
        serde_json::json!({
            "schema_version": 1,
            "complete": true,
            "effective_date": effective,
            "artifacts": artifacts,
        })
        .to_string()
    }

    fn treasury_today() -> Manifest {
        parse(
            manifest_json(
                "2026-12-01",
                &[
                    "par-yield-curve-rates-1990-1999.csv",
                    "par-yield-curve-rates-1990-2023.csv",
                    "par-yield-curve-rates-2000-2009.csv",
                    "par-yield-curve-rates-2010-2019.csv",
                    "par-yield-curve-rates-2020-2023.csv",
                    "par-yield-curve-rates-2024.csv",
                    "par-yield-curve-rates-2025.csv",
                    "par-yield-curve-rates-2026.csv",
                    "par-yield-curve-rates-2026.xml",
                    "par-yield-curve-render-2026.xml",
                    "par-real-yield-curve-rates-2026.csv",
                    "/resource-center/data-chart-center/interest-rates/current-month/par-yield-curve/csv/current-month.csv",
                    "/api/rates/daily_treasury_yield_curve/current.json",
                ],
            )
            .as_bytes(),
        )
        .unwrap()
    }

    fn names(covers: &[Cover<'_>]) -> Vec<(String, Vec<i16>)> {
        covers
            .iter()
            .map(|cover| (cover.archive.name.clone(), cover.years.clone()))
            .collect()
    }

    #[test]
    fn only_par_yield_curve_csv_archives_are_taken() {
        let manifest = treasury_today();
        assert_eq!(manifest.effective_date, date(2026, 12, 1));
        let taken: Vec<_> = manifest
            .archives
            .iter()
            .map(|a| (a.name.as_str(), a.first_year, a.last_year))
            .collect();
        assert_eq!(
            taken,
            [
                ("par-yield-curve-rates-1990-1999.csv", 1990, 1999),
                ("par-yield-curve-rates-1990-2023.csv", 1990, 2023),
                ("par-yield-curve-rates-2000-2009.csv", 2000, 2009),
                ("par-yield-curve-rates-2010-2019.csv", 2010, 2019),
                ("par-yield-curve-rates-2020-2023.csv", 2020, 2023),
                ("par-yield-curve-rates-2024.csv", 2024, 2024),
                ("par-yield-curve-rates-2025.csv", 2025, 2025),
                ("par-yield-curve-rates-2026.csv", 2026, 2026),
            ]
        );
        assert_eq!(
            manifest.archives[0].path,
            format!("{DIR}/par-yield-curve-rates-1990-1999.csv")
        );
    }

    #[test]
    fn paths_outside_the_archive_folder_or_with_odd_names_are_skipped() {
        let manifest = parse(
            manifest_json(
                "2026-12-01",
                &[
                    "par-yield-curve-rates-2025.csv",
                    "/elsewhere/par-yield-curve-rates-2026.csv",
                    "par-yield-curve-rates-26.csv",
                    "par-yield-curve-rates-2026-2025.csv",
                    "par-yield-curve-rates-1900-2026.csv",
                    "par-yield-curve-rates-2026.csv?x=1",
                    "../par-yield-curve-rates-2026.csv",
                    "relative/daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                    "par-yield-curve-rates-202a.csv",
                    // Absolute and in a folder of that name, but holding `..`, `?`, `#` or `\`.
                    "/x/../daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                    "/x?y/daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                    "/x#y/daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                    "/x\\y/daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                ],
            )
            .as_bytes(),
        )
        .unwrap();
        let taken: Vec<_> = manifest.archives.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(taken, ["par-yield-curve-rates-2025.csv"]);
    }

    #[test]
    fn a_manifest_that_does_not_decode_or_has_no_date_is_a_changed_manifest() {
        for body in [
            "<!doctype html><html>",
            "{}",
            r#"{"effective_date":"12/01/2026","artifacts":[]}"#,
            // Decodes, but lists no par yield curve archive.
            r#"{"effective_date":"2026-12-01","artifacts":[]}"#,
            r#"{"effective_date":"2026-12-01","artifacts":[{"path":"/api/rates/x.json"}]}"#,
        ] {
            assert!(
                matches!(
                    parse(body.as_bytes()),
                    Err(UsTreasuryError::ManifestChanged { .. })
                ),
                "{body}"
            );
        }
        // Not complete: used anyway.
        let mut body: serde_json::Value = serde_json::from_str(&manifest_json(
            "2026-12-01",
            &["par-yield-curve-rates-2026.csv"],
        ))
        .unwrap();
        body["complete"] = false.into();
        assert_eq!(
            parse(body.to_string().as_bytes()).unwrap().archives.len(),
            1
        );
    }

    #[test]
    fn each_year_comes_from_the_narrowest_archive_holding_it() {
        let manifest = treasury_today();
        let covers = plan_cover(&manifest, &(date(1999, 6, 1)..=date(2026, 3, 1))).unwrap();
        assert_eq!(
            names(&covers),
            [
                ("par-yield-curve-rates-1990-1999.csv".into(), vec![1999]),
                (
                    "par-yield-curve-rates-2000-2009.csv".into(),
                    (2000..=2009).collect()
                ),
                (
                    "par-yield-curve-rates-2010-2019.csv".into(),
                    (2010..=2019).collect()
                ),
                (
                    "par-yield-curve-rates-2020-2023.csv".into(),
                    (2020..=2023).collect()
                ),
                ("par-yield-curve-rates-2024.csv".into(), vec![2024]),
                ("par-yield-curve-rates-2025.csv".into(), vec![2025]),
                ("par-yield-curve-rates-2026.csv".into(), vec![2026]),
            ]
        );
    }

    #[test]
    fn years_before_the_series_or_after_the_effective_date_need_no_archive() {
        let manifest = treasury_today();
        assert_eq!(
            plan_cover(&manifest, &(date(1985, 1, 1)..=date(1989, 12, 31))).unwrap(),
            []
        );
        assert_eq!(
            plan_cover(&manifest, &(date(2027, 1, 1)..=date(2028, 1, 1))).unwrap(),
            []
        );
        let covers = plan_cover(&manifest, &(date(1989, 1, 1)..=date(1990, 1, 5))).unwrap();
        assert_eq!(
            names(&covers),
            [("par-yield-curve-rates-1990-1999.csv".into(), vec![1990])]
        );
    }

    #[test]
    fn a_year_the_series_should_have_with_no_archive_is_a_changed_manifest() {
        // 2027 has begun (effective date in 2027) but no 2027 archive is listed.
        let manifest =
            parse(manifest_json("2027-01-05", &["par-yield-curve-rates-2026.csv"]).as_bytes())
                .unwrap();
        let error = plan_cover(&manifest, &(date(2026, 12, 1)..=date(2027, 1, 31))).unwrap_err();
        assert!(error.to_string().contains("2027"), "{error}");
        // The 1990s file is gone.
        let manifest =
            parse(manifest_json("2026-12-01", &["par-yield-curve-rates-2000-2009.csv"]).as_bytes())
                .unwrap();
        assert!(plan_cover(&manifest, &(date(1995, 1, 1)..=date(2000, 1, 31))).is_err());
    }

    #[test]
    fn equally_narrow_archives_are_chosen_by_path() {
        let manifest = parse(
            manifest_json(
                "2026-12-01",
                &[
                    "/b/daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                    "/a/daily-treasury-rate-archives/par-yield-curve-rates-2026.csv",
                ],
            )
            .as_bytes(),
        )
        .unwrap();
        let covers = plan_cover(&manifest, &(date(2026, 1, 1)..=date(2026, 2, 1))).unwrap();
        assert_eq!(covers.len(), 1);
        assert!(covers[0].archive.path.starts_with("/a/"));
    }

    #[test]
    fn a_wide_archive_can_serve_years_on_both_sides_of_a_narrower_one() {
        let manifest = parse(
            manifest_json(
                "2026-12-01",
                &[
                    "par-yield-curve-rates-2020-2023.csv",
                    "par-yield-curve-rates-2021.csv",
                ],
            )
            .as_bytes(),
        )
        .unwrap();
        let covers = plan_cover(&manifest, &(date(2020, 1, 1)..=date(2022, 12, 31))).unwrap();
        assert_eq!(
            names(&covers),
            [
                (
                    "par-yield-curve-rates-2020-2023.csv".to_owned(),
                    vec![2020, 2022]
                ),
                ("par-yield-curve-rates-2021.csv".to_owned(), vec![2021]),
            ]
        );
    }
}
