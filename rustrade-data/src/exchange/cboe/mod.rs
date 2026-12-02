//! Cboe (behind the `cboe` feature): daily history of the VIX family of indices, and VX futures,
//! from the files Cboe publishes on its website. No account or key is needed.
//!
//! - [`CboeClient::index_history`]: an index's whole daily history ([`IndexDay`]s), for the
//!   VIX term structure ([`CboeIndex::VIX`], [`VIX9D`](CboeIndex::VIX9D),
//!   [`VIX3M`](CboeIndex::VIX3M), [`VIX6M`](CboeIndex::VIX6M), [`VIX1Y`](CboeIndex::VIX1Y)) or
//!   any other index Cboe publishes one for.
//! - [`CboeClient::vx_expirations`]: every VX contract and its expiry ([`VxExpiration`]s),
//!   expired and listed, from Cboe's own lists.
//! - [`CboeClient::vx_daily`]: one VX contract's daily prices, settlement, volume and open
//!   interest ([`VxDay`]s), from May 2013's contracts on.
//!
//! # ⚠️ Data use: personal, non-commercial only
//! **This crate's MIT licence covers this code, not the data it retrieves.** Cboe's website terms
//! (<https://www.cboe.com/terms/>) allow you to view, print and download one copy of the data for
//! your **personal non-commercial use**. Without Cboe's written consent they do not allow you to
//! copy or store it for others, redistribute or republish it, build a derivative work from it
//! (such as a financial product, service or index), or use it to verify or correct other data.
//! Read the terms before use; anything beyond them needs Cboe's consent.
//!
//! # Expiries come from Cboe's lists
//! A VX contract settles on the Wednesday 30 days before the next month's S&P 500 option expiry,
//! moved earlier when an exchange holiday falls on either day. A rule for that needs an exchange
//! holiday calendar, and gets the holiday cases wrong without one (six monthly expiries from 2014
//! to 2026 differ from the plain rule). So the client reads each contract's expiry from Cboe's
//! final settlement prices and its list of listed contracts, never from a rule. Weekly contracts
//! are in both lists too. The monthly contracts of January to April 2013 are in neither; their
//! daily files can still be read by expiry date.
//!
//! # What the files say
//! - **Zero means no value in a futures file:** a day with no trade has a zero open, high, low
//!   and close beside a real settlement, and the rows of 2013 have a zero settlement. Those
//!   prices are `None` in a [`VxDay`], never zero. An index file does not use zero so.
//! - **No consistency check:** Cboe's files have days whose high or low does not bound the
//!   others (in the VIX history and in futures files), and rows are returned as given.
//! - **Close-only indices:** some histories give only a close (`DATE,VVIX`); others give one
//!   only in their oldest rows, repeated as open, high and low.
//!
//! # Point in time
//! Each row carries `known_at`, the earliest instant it is known to have been public, never later
//! than `observed_at`, when its file was read:
//! - an [`IndexDay`]: the end of its date in New York (00:00 New York the next day);
//! - a [`VxDay`]: the end of the day **after** its trade date in New York, because Cboe revises a
//!   day's open interest the next day and its files trail its settlement list by about a session.
//!
//! Cboe may revise a published day; the client returns the values as they stand when read.
//!
//! # Example
//! ```no_run
//! # #[cfg(feature = "cboe")]
//! # async fn run() -> Result<(), rustrade_data::exchange::cboe::CboeError> {
//! use rustrade_data::exchange::cboe::{CboeClient, CboeIndex, VxStatus};
//!
//! // Cboe's data is for personal non-commercial use only: see "Data use" above.
//! let client = CboeClient::new()?;
//! let vix = client.index_history(&CboeIndex::VIX).await?;
//! println!("VIX closes: {} days", vix.len());
//!
//! let front = client
//!     .vx_expirations()
//!     .await?
//!     .into_iter()
//!     .find(|contract| contract.status == VxStatus::Listed)
//!     .expect("a listed contract");
//! for day in client.vx_daily(front.expiry).await? {
//!     println!("{} {} settle {:?}", front.symbol, day.trade_date, day.settle);
//! }
//! # Ok(())
//! # }
//! ```

mod client;
mod error;
mod index;
mod parse;
mod vx;

pub use client::CboeClient;
pub use error::CboeError;
pub use index::{CboeIndex, IndexDay, ParseCboeIndexError};
pub use vx::{VxDay, VxExpiration, VxKind, VxStatus};
