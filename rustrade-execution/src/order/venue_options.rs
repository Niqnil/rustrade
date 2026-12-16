use rustrade_instrument::exchange::ExchangeId;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Options for an order that one venue alone takes, set on
/// [`RequestOpen::venue_options`](super::request::RequestOpen::venue_options): one variant per
/// venue.
///
/// The client for that venue reads its own variant. Every other client, and the simulated venue
/// unless it is told otherwise, refuses a request carrying one, unsent, with
/// [`OrderError::UnsupportedVenueOptions`](crate::error::OrderError::UnsupportedVenueOptions):
/// placing the order without the options would work it differently from what its sender asked.
///
/// `#[non_exhaustive]`, so a venue can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueOrderOptions {
    /// Interactive Brokers: read by the `ibkr` client.
    Ibkr(IbkrOrderOptions),
}

impl VenueOrderOptions {
    /// The venue that takes these options.
    pub fn venue(&self) -> ExchangeId {
        match self {
            Self::Ibkr(_) => ExchangeId::Ibkr,
        }
    }
}

impl fmt::Display for VenueOrderOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ibkr(options) => write!(f, "{} options {options}", self.venue()),
        }
    }
}

impl From<IbkrOrderOptions> for VenueOrderOptions {
    fn from(options: IbkrOrderOptions) -> Self {
        Self::Ibkr(options)
    }
}

/// Interactive Brokers' own order options: see [`VenueOrderOptions::Ibkr`].
///
/// `#[non_exhaustive]`, so an option can be added without breaking a caller. Build one with
/// [`IbkrOrderOptions::new`] and the `with_*` methods.
#[non_exhaustive]
#[derive(Debug, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct IbkrOrderOptions {
    /// The IB algo that works the order, or `None` for an order IB routes as it is.
    ///
    /// `#[serde(default)]` so options serialised before a field was added still load.
    #[serde(default)]
    pub algo: Option<IbAlgo>,
}

impl IbkrOrderOptions {
    /// Options that set nothing: the order is sent as it would be without them.
    pub fn new() -> Self {
        Self::default()
    }

    /// These options with the order worked by `algo`.
    #[must_use]
    pub fn with_algo(self, algo: IbAlgo) -> Self {
        Self {
            algo: Some(algo),
            ..self
        }
    }
}

impl fmt::Display for IbkrOrderOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.algo {
            Some(algo) => write!(f, "{{ algo: {algo} }}"),
            None => f.write_str("{}"),
        }
    }
}

/// An algo of IB's own that works an order at IB once it is placed: it keeps working if the
/// sender disconnects.
///
/// `#[non_exhaustive]`, so an algo can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IbAlgo {
    /// IB's Adaptive algo: IB works the order between the bid and the ask, trading time for
    /// price as `priority` says.
    ///
    /// IB takes it on a SMART-routed, single-leg order, and works it in regular trading hours
    /// only: one sent outside them is held until the session opens. IB refuses one routed to a
    /// named exchange; which products it covers is IB's call. IB documents it for limit and
    /// market orders good for the day, but has also accepted and worked a stop-limit order and a
    /// good-till-cancelled one, so the IBKR client leaves the order's type and time in force to
    /// IB's answer rather than refuse them unsent.
    Adaptive {
        /// How urgently IB fills the order.
        priority: AdaptivePriority,
    },
}

impl fmt::Display for IbAlgo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Adaptive { priority } => write!(f, "Adaptive ({priority})"),
        }
    }
}

/// How urgently IB's [Adaptive](IbAlgo::Adaptive) algo fills an order: from a fast fill nearer
/// the far side of the spread, to a slower one nearer the near side.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdaptivePriority {
    /// Fills fastest, at prices nearer the far side of the spread.
    Urgent,
    /// Balances fill time and price.
    Normal,
    /// Fills slowest, at prices nearer the near side of the spread.
    Patient,
}

impl AdaptivePriority {
    /// The value IB names this priority by (`adaptivePriority`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Urgent => "Urgent",
            Self::Normal => "Normal",
            Self::Patient => "Patient",
        }
    }
}

impl fmt::Display for AdaptivePriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// IBKR options working an order by Adaptive at normal priority: what the clients' tests send.
#[cfg(test)]
pub(crate) fn ibkr_adaptive() -> VenueOrderOptions {
    VenueOrderOptions::Ibkr(IbkrOrderOptions::new().with_algo(IbAlgo::Adaptive {
        priority: AdaptivePriority::Normal,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_name_their_venue_and_display_the_algo() {
        let options =
            VenueOrderOptions::from(IbkrOrderOptions::new().with_algo(IbAlgo::Adaptive {
                priority: AdaptivePriority::Patient,
            }));
        assert_eq!(options.venue(), ExchangeId::Ibkr);
        assert_eq!(
            options.to_string(),
            format!(
                "{} options {{ algo: Adaptive (Patient) }}",
                ExchangeId::Ibkr
            )
        );
        assert_eq!(
            VenueOrderOptions::from(IbkrOrderOptions::new()).to_string(),
            format!("{} options {{}}", ExchangeId::Ibkr)
        );
    }

    #[test]
    fn priorities_carry_the_names_ib_takes() {
        assert_eq!(AdaptivePriority::Urgent.as_str(), "Urgent");
        assert_eq!(AdaptivePriority::Normal.as_str(), "Normal");
        assert_eq!(AdaptivePriority::Patient.as_str(), "Patient");
    }

    #[test]
    #[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
    fn options_round_trip_through_json() {
        let options =
            VenueOrderOptions::Ibkr(IbkrOrderOptions::new().with_algo(IbAlgo::Adaptive {
                priority: AdaptivePriority::Urgent,
            }));
        let json = serde_json::to_string(&options).unwrap();
        assert_eq!(
            json,
            r#"{"ibkr":{"algo":{"adaptive":{"priority":"urgent"}}}}"#
        );
        assert_eq!(
            serde_json::from_str::<VenueOrderOptions>(&json).unwrap(),
            options
        );
        assert_eq!(
            serde_json::from_str::<VenueOrderOptions>(r#"{"ibkr":{}}"#).unwrap(),
            VenueOrderOptions::Ibkr(IbkrOrderOptions::new())
        );
    }
}
