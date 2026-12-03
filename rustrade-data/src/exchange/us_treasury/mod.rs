//! US Treasury (behind the `us-treasury` feature): the daily par yield curve, Treasury's
//! constant maturity Treasury (CMT) rates, as [`ParYieldCurve`]s, from 1990.
//!
//! Treasury publishes the yield on a Treasury security at fixed maturities ([`Tenor`]s, one month
//! to thirty years) for every business day, read off a par yield curve it fits to the market's
//! closing bid prices. [`UsTreasuryClient::par_yield_curve`] reads them for a range of dates. No
//! account or key is needed.
//!
//! # Data use
//! The rates are a work of the US federal government, which is not under copyright in the United
//! States (17 U.S.C. § 105), and Treasury states no restriction on reusing them.
//!
//! # What the files say
//! - **Yields are percent, bond-equivalent, two decimals** (older years give fewer: `8`, `7.9`).
//!   Converting them to a continuously compounded rate, or reading a tenor between two of these,
//!   is the caller's.
//! - **An empty cell is a yield Treasury did not give** that day, never zero; its tenor is absent
//!   from the curve. A day with no yield at all is left out.
//! - **Business days only.** A day Treasury did not publish has no curve; the client does not
//!   carry a curve forward.
//!
//! ## Tenors over time
//! Treasury has added and dropped maturities. A [`Tenor`] is a length parsed from each column's
//! header, so a maturity Treasury adds later is read without a change here; a header that is not
//! a maturity refuses the file ([`UsTreasuryError::HeaderChanged`]). From the files as of
//! December 2026:
//!
//! | Tenor | Given |
//! |---|---|
//! | 3 and 6 Mo; 1, 2, 3, 5, 7 and 10 Yr | from 1990 |
//! | 20 Yr | from October 1993 |
//! | 30 Yr | 1990 to February 2002, and from February 2006 |
//! | 1 Mo | from July 2001 |
//! | 2 Mo | from October 2018 |
//! | 4 Mo | from October 2022 |
//! | 1.5 Mo (labelled `1.5 Month`) | from 2025 |
//!
//! # Point in time
//! A day's curve is built from quotes near 15:30 New York time and published later that day (one
//! observed day: 15:46 New York). Each [`ParYieldCurve`] is therefore stamped
//! [`known_at`](ParYieldCurve::known_at) the end of its date in New York (00:00 the next day),
//! the latest its date allows, or the time it was read if that is earlier, so no curve is known
//! later than it was fetched. Treasury may correct a published day later; the client returns the
//! values as they stand when read ([`observed_at`](ParYieldCurve::observed_at)).
//!
//! # How the files are found
//! Treasury lists its published files in a manifest and keeps the series in archive files: one
//! per decade to 2019, one for 2020–2023, then one per year, the current year's holding the latest
//! day. The client reads the manifest and fetches only the files a range needs, so callers never
//! name a file. If the manifest stops describing those archives, the client fails with
//! [`UsTreasuryError::ManifestChanged`] rather than return a shorter series.
//!
//! # Example
//! ```no_run
//! # #[cfg(feature = "us-treasury")]
//! # async fn run() -> Result<(), rustrade_data::exchange::us_treasury::UsTreasuryError> {
//! use rustrade_data::exchange::us_treasury::{Tenor, UsTreasuryClient};
//!
//! let client = UsTreasuryClient::new()?;
//! let day = jiff::civil::date;
//! let curves = client
//!     .par_yield_curve(day(2026, 11, 2)..=day(2026, 11, 30))
//!     .await?;
//! for curve in &curves {
//!     println!("{} 3 Mo: {:?}", curve.date, curve.get(Tenor::MONTH_3));
//! }
//! # Ok(())
//! # }
//! ```

mod archive;
mod client;
mod curve;
mod error;
mod manifest;
mod tenor;

pub use client::{DEFAULT_BASE_URL, USER_AGENT, UsTreasuryClient};
pub use curve::{DuplicateTenor, ParYieldCurve};
pub use error::UsTreasuryError;
pub use tenor::{ParseTenorError, Tenor};
