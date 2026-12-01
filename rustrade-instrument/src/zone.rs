//! Time zones by IANA name, from the time zone database compiled into this crate.
//!
//! Every zone this workspace resolves by name comes from that one copy of the database, never
//! from the host's `/usr/share/zoneinfo`. So a backtest gives the same local times on every host,
//! including one with no system database at all, such as a minimal container image. The cost is
//! that the rules are only as current as the copy: [`TZDB_VERSION`] says which release it is, for
//! a caller to record beside its results. A newer release comes with
//! `cargo update -p jiff-tzdb`, with no change to this crate.
//!
//! A caller who wants the host's rules instead, or a zone the database lacks, can build a
//! [`TimeZone`] itself (for example `jiff::tz::TimeZone::system()` or
//! `jiff::tz::db().get(name)`) and pass that in wherever a `TimeZone` is taken. Only zones this
//! workspace names for itself, and zones read back from serialised configuration, come from the
//! compiled-in copy.

use jiff::tz::{TimeZone, TimeZoneDatabase};
use std::sync::LazyLock;
use thiserror::Error;

/// The release of the IANA time zone database this crate resolves zone names from, such as
/// `"2026f"`.
pub const TZDB_VERSION: &str = jiff_tzdb::VERSION;

/// The zone named `name` (an IANA identifier such as `"America/New_York"`, matched without
/// regard to ASCII case), from the compiled-in database.
///
/// # Errors
/// [`UnknownZone`] if the database has no zone of that name.
pub fn get(name: &str) -> Result<TimeZone, UnknownZone> {
    TimeZoneDatabase::bundled()
        .get(name)
        .map_err(|_| UnknownZone {
            name: name.to_owned(),
        })
}

/// `America/New_York`, the zone US exchanges keep their sessions in.
///
/// Borrowed from a value built on first use, so a per-row conversion costs no reference count;
/// clone it where an owned zone is needed.
pub fn new_york() -> &'static TimeZone {
    static NEW_YORK: LazyLock<TimeZone> = LazyLock::new(|| {
        #[allow(clippy::expect_used)] // A name in every release of the database, so a constant.
        get("America/New_York").expect("the compiled-in database has America/New_York")
    });
    &NEW_YORK
}

/// The IANA name a zone is serialised under: its primary name, so an alias such as `US/Eastern`
/// is written as `America/New_York`, or `None` if it has no IANA name (a fixed offset, a POSIX
/// rule, or a zone read from a file without its name).
pub fn name(zone: &TimeZone) -> Option<&str> {
    zone.primary_iana_name().or_else(|| zone.iana_name())
}

/// No zone of this name is in the compiled-in database.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("no time zone named {name:?} in the IANA database {TZDB_VERSION} compiled into rustrade")]
pub struct UnknownZone {
    /// The name asked for.
    pub name: String,
}

/// Serde for a [`TimeZone`] field, as its IANA name, resolved through the compiled-in database
/// on the way in.
///
/// `#[serde(with = "rustrade_instrument::zone::serde_name")]`. Serialising a zone with no IANA
/// name (see [`name`]) is an error.
pub mod serde_name {
    use jiff::tz::TimeZone;
    use serde::{Deserialize, Deserializer, Serializer, de, ser};

    /// Serialise `zone` as its IANA name.
    ///
    /// # Errors
    /// If `zone` has no IANA name.
    pub fn serialize<S: Serializer>(zone: &TimeZone, serializer: S) -> Result<S::Ok, S::Error> {
        match super::name(zone) {
            Some(name) => serializer.serialize_str(name),
            None => Err(ser::Error::custom(
                "a time zone with no IANA name cannot be serialised",
            )),
        }
    }

    /// Deserialise an IANA name into its zone.
    ///
    /// # Errors
    /// If the compiled-in database has no zone of that name.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TimeZone, D::Error> {
        let name = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        super::get(&name).map_err(de::Error::custom)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn names_resolve_from_the_compiled_in_database() {
        let zone = get("america/new_york").unwrap();
        assert_eq!(name(&zone), Some("America/New_York"));
        assert_eq!(new_york(), &zone);
        assert_eq!(
            get("Mars/Olympus_Mons"),
            Err(UnknownZone {
                name: "Mars/Olympus_Mons".to_owned()
            })
        );
        assert!(!TZDB_VERSION.is_empty());
    }

    #[test]
    fn an_alias_is_named_by_its_primary_name_and_a_fixed_offset_has_none() {
        assert_eq!(name(&get("US/Eastern").unwrap()), Some("America/New_York"));
        assert_eq!(name(&TimeZone::UTC), Some("UTC"));
        assert_eq!(name(&TimeZone::fixed(jiff::tz::offset(5))), None);
    }

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Holder {
        #[serde(with = "serde_name")]
        zone: TimeZone,
    }

    #[test]
    fn a_zone_field_round_trips_by_name_and_an_unnamed_zone_is_refused() {
        let holder = Holder {
            zone: get("Europe/London").unwrap(),
        };
        let json = serde_json::to_string(&holder).unwrap();
        assert_eq!(json, r#"{"zone":"Europe/London"}"#);
        assert_eq!(serde_json::from_str::<Holder>(&json).unwrap(), holder);

        let unknown = serde_json::from_str::<Holder>(r#"{"zone":"Nowhere/Town"}"#);
        assert!(unknown.unwrap_err().to_string().contains("Nowhere/Town"));
        let fixed = Holder {
            zone: TimeZone::fixed(jiff::tz::offset(-3)),
        };
        assert!(serde_json::to_string(&fixed).is_err());
    }
}
