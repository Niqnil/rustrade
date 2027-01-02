//! What traded before a simulation's session, for the venues that measure it: see
//! [`MarketHistory`].

use super::market::{VenueMarketUpdate, observe};
use crate::error::RustradeError;
use fnv::FnvHashMap;
use jiff::Timestamp;
use rustrade_data::event::MarketEvent;
use rustrade_execution::{
    exchange::mock::SimulatedVenue,
    map::generate_execution_instrument_map,
    market::{MarketBar, MarketObservation, MarketSnapshot, MarketTrade},
};
use rustrade_instrument::{index::IndexedInstruments, instrument::InstrumentIndex};
use std::sync::Arc;

/// The bars and trades of some instruments from before a session starts, which fill the window a
/// simulated venue measures market impact over
/// ([`MarketImpactConfig`](rustrade_execution::impact::MarketImpactConfig)), so that an order can
/// take from the session's first instant.
///
/// Give it to a venue with
/// [`SimVenueOptions::with_market_history`](super::SimVenueOptions::with_market_history). It fills
/// the window and nothing else, and the `Engine` is never shown it: see
/// [`SimulatedVenue::with_market_history`].
///
/// It is held in memory, and a clone shares it, so every run of a sweep can be given the same one.
/// Only the last window of it counts. Bars do as well as trades here and are far fewer: a day of
/// one-minute bars is 1,440 of them an instrument.
#[derive(Debug, Clone)]
pub struct MarketHistory {
    traded: Arc<[PastTrading]>,
}

/// One bar that ended, or trade that happened, at `time`.
#[derive(Debug, Clone, Copy)]
struct PastTrading {
    instrument: InstrumentIndex,
    time: Timestamp,
    traded: Traded,
}

#[derive(Debug, Clone, Copy)]
enum Traded {
    Bar(MarketBar),
    Trade(MarketTrade),
}

impl PastTrading {
    fn observation(&self) -> MarketObservation {
        let observation = MarketObservation::new(MarketSnapshot::from_last_price(None));
        match self.traded {
            Traded::Bar(bar) => observation.with_bar(Some(bar)),
            Traded::Trade(trade) => observation.with_trade(Some(trade)),
        }
    }
}

impl MarketHistory {
    /// The bars and trades among `events`, read as a venue reads them from its feed. Anything else,
    /// such as a quote, is left out.
    ///
    /// They may come in any order, one instrument after the other for instance: they are read by
    /// [`time_exchange`](MarketEvent::time_exchange), and in the order given at one instant.
    ///
    /// # Caller obligations
    /// - Every bar has ended by the session's start, and every trade is from before it. What builds
    ///   or runs the session refuses a history that goes on into it. For a live feed that is the
    ///   instant the venue is added, so leave out the bar still under way.
    /// - Prices and volumes are on the scale the instrument trades at when the session starts:
    ///   restated for every split by then.
    pub fn new<Kind>(events: impl IntoIterator<Item = MarketEvent<InstrumentIndex, Kind>>) -> Self
    where
        Kind: VenueMarketUpdate,
    {
        let mut events = events.into_iter().collect::<Vec<_>>();
        // Read out of order, a bar older than the last would be dropped as no news.
        events.sort_by_key(|event| event.time_exchange);
        let mut states = FnvHashMap::<InstrumentIndex, Kind::State>::default();
        let traded = events
            .into_iter()
            .filter_map(|event| {
                let observation = observe(states.entry(event.instrument).or_default(), &event);
                let traded = match (observation.bar, observation.trade) {
                    (Some(bar), _) => Traded::Bar(bar),
                    (None, Some(trade)) => Traded::Trade(trade),
                    (None, None) => return None,
                };
                Some(PastTrading {
                    instrument: event.instrument,
                    time: event.time_exchange,
                    traded,
                })
            })
            .collect();
        Self { traded }
    }

    /// `venue`, having counted what this holds of the instruments it lists.
    ///
    /// # Errors
    /// [`RustradeError::ExecutionBuilder`] if the venue refuses it, if it names an instrument not
    /// in `instruments`, or if it holds nothing of an instrument `venue` lists.
    pub(super) fn fill(
        &self,
        venue: SimulatedVenue,
        instruments: &IndexedInstruments,
    ) -> Result<SimulatedVenue, RustradeError> {
        let exchange = venue.exchange;
        let refused = |reason: String| {
            RustradeError::ExecutionBuilder(format!(
                "simulated venue {exchange} cannot use its market history: {reason}"
            ))
        };
        let listed = instruments.instruments().len();
        if let Some(unknown) = self
            .traded
            .iter()
            .find(|past| past.instrument.index() >= listed)
        {
            return Err(refused(format!(
                "it names instrument {}, and {listed} are indexed",
                unknown.instrument.index()
            )));
        }
        let map = generate_execution_instrument_map(instruments, exchange)?;
        let mut own = self
            .traded
            .iter()
            .filter_map(|past| {
                let name = map.find_own_instrument_name_exchange(past.instrument)?;
                Some((name, past.time, past.observation()))
            })
            .peekable();
        if own.peek().is_none() {
            return Err(refused(
                "it holds no bar or trade of an instrument the venue lists".to_string(),
            ));
        }
        venue
            .with_market_history(own)
            .map_err(|error| refused(error.to_string()))
    }
}
