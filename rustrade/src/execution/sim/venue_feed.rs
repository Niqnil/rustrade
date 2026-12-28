//! What a simulation keeps about its venue feed: market data its venues see and its `Engine`
//! does not. See [`SimRunner::with_venue_feed`](super::SimRunner::with_venue_feed).

use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_execution::market::{MarketBar, MarketObservation};
use rustrade_instrument::instrument::InstrumentIndex;
use serde::{Deserialize, Serialize};
use std::{collections::hash_map::Entry, sync::atomic::AtomicU64, time::Duration};
use thiserror::Error;
use tracing::warn;

/// How many strategy bars had nothing traded in the venue feed over them, for the process: the
/// warning is logged on the 1st, 2nd, 4th, 8th … only.
static BARS_WITHOUT_FEED: AtomicU64 = AtomicU64::new(0);

/// How many strategy bars reached prices the venue feed never showed, for the process: the warning
/// is logged on the 1st, 2nd, 4th, 8th … only.
static BARS_BEYOND_FEED: AtomicU64 = AtomicU64::new(0);

/// Why a simulation could not use the venue feed it was given.
///
/// `#[non_exhaustive]`: a later check adds a variant without a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, Error)]
#[non_exhaustive]
pub enum VenueFeedError {
    /// The strategy's feed has a bar with no period on an instrument the venue feed covers.
    ///
    /// The venues would not know when the bar began, and so whether it repeats trading they
    /// already matched orders against: they could fill an order from a price that traded before it
    /// arrived. Give the bar its period, for a `Candle` with
    /// [`with_period`](rustrade_data::subscription::candle::Candle::with_period).
    #[error(
        "the strategy's bar at {time} on instrument {} has no period, so the venues cannot tell \
         what it repeats of the venue feed: give every bar its period",
        .instrument.index()
    )]
    BarWithoutPeriod {
        instrument: InstrumentIndex,
        time: Timestamp,
    },
    /// An event of the feed is stamped before the one ahead of it.
    #[error(
        "a venue feed must be sorted ascending by MarketEvent::time_exchange, but an event \
         stamped {time} follows one stamped {previous}"
    )]
    NotAscending {
        time: Timestamp,
        previous: Timestamp,
    },
    /// No event of the feed reached a venue, so every order was matched as if there were no feed.
    ///
    /// Usually the feed is of other dates than the strategy's, or its events name instruments no
    /// venue lists.
    #[error(
        "no event of the venue feed reached a venue before the strategy's data ended: {early} \
         were stamped before the session start, and {unlisted} name an instrument no venue lists"
    )]
    ReachedNoVenue { early: u64, unlisted: u64 },
}

/// What a [`SimCore`](super::SimCore) knows of its venue feed. Empty when it has none.
#[derive(Debug, Default)]
pub(super) struct VenueFeedLog {
    /// Whether a feed was given at all, which one that reached no venue must be told from.
    supplied: bool,
    /// The instant of the last event taken from the feed.
    last: Option<Timestamp>,
    /// The instruments the feed has given a venue something on.
    covered: fnv::FnvHashMap<InstrumentIndex, Covered>,
    /// How many events were stamped before the session start.
    early: u64,
    /// How many events name an instrument no venue lists.
    unlisted: u64,
}

/// What the feed has shown of one instrument.
#[derive(Debug, Default)]
struct Covered {
    /// The longest bar the feed has given.
    longest_bar: Option<Duration>,
    /// Whether the feed's bars were reported as no finer than the strategy's.
    reported_coarse: bool,
    /// The lowest and highest price the feed has traded at since the strategy's last bar of each
    /// period, or `None` where it has shown no trading since. One entry per timeframe the strategy
    /// reads, since a bar of one says nothing about where a bar of another began.
    traded: Vec<(Duration, Option<(Decimal, Decimal)>)>,
}

/// How a strategy bar fits what the feed has shown. The default is a bar with nothing to report.
#[derive(Debug, Default, PartialEq, Eq)]
struct Fit {
    /// The feed's longest bar, where it is no shorter than this one and was not reported before.
    no_finer: Option<Duration>,
    shown: Shown,
}

/// What the feed traded at over a strategy bar.
#[derive(Debug, Default, PartialEq, Eq)]
enum Shown {
    /// Every price the bar reached, or there is nothing to compare.
    #[default]
    Enough,
    /// Nothing at all.
    Nothing,
    /// Only prices from `low` to `high`, which the bar went beyond.
    Within { low: Decimal, high: Decimal },
}

impl VenueFeedLog {
    /// Notes that a feed was given.
    pub(super) fn supply(&mut self) {
        self.supplied = true;
    }

    /// Whether an event at `time` comes before the session starting at `start`, and so is to be
    /// left out. Counts it if it does.
    pub(super) fn skips(&mut self, time: Timestamp, start: Timestamp) -> bool {
        // Once the feed has reached the session, an earlier event is out of order, not early.
        let early = self.last.is_none() && time < start;
        if early {
            self.early += 1;
        }
        early
    }

    /// Takes the feed's next event, at `time`.
    pub(super) fn advance(&mut self, time: Timestamp) -> Result<(), VenueFeedError> {
        match self.last {
            Some(previous) if time < previous => {
                Err(VenueFeedError::NotAscending { time, previous })
            }
            _ => {
                self.last = Some(time);
                Ok(())
            }
        }
    }

    /// Records an event of the feed on `instrument` which `reached` a venue, or none.
    pub(super) fn record(
        &mut self,
        instrument: InstrumentIndex,
        observation: &MarketObservation,
        reached: bool,
    ) {
        if !reached {
            self.unlisted += 1;
            if self.unlisted == 1 {
                warn!(
                    instrument = instrument.index(),
                    "the venue feed has events on an instrument no simulated venue lists - \
                     leaving them out"
                );
            }
            return;
        }

        let covered = match self.covered.entry(instrument) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Covered::default()),
        };
        let bar = observation.bar;
        covered.longest_bar = covered.longest_bar.max(bar.and_then(|bar| bar.period));

        let traded = bar
            .map(|bar| (bar.low, bar.high))
            .or_else(|| observation.trade.map(|trade| (trade.price, trade.price)));
        if let Some((low, high)) = traded {
            for (_, range) in &mut covered.traded {
                *range = Some(range.map_or((low, high), |(lowest, highest)| {
                    (lowest.min(low), highest.max(high))
                }));
            }
        }
    }

    /// Whether the feed has given a venue anything on `instrument`.
    pub(super) fn covers(&self, instrument: InstrumentIndex) -> bool {
        self.covered.contains_key(&instrument)
    }

    /// Checks `bar`, which the strategy's feed has on `instrument` at `time`, against what the
    /// venue feed has shown, and warns where the two do not fit.
    pub(super) fn judge(
        &mut self,
        instrument: InstrumentIndex,
        time: Timestamp,
        bar: &MarketBar,
    ) -> Result<(), VenueFeedError> {
        let Fit { no_finer, shown } = self.fit(instrument, time, bar)?;

        if let Some(feed_period) = no_finer {
            warn!(
                instrument = instrument.index(),
                ?feed_period,
                strategy_period = ?bar.period,
                "the venue feed's bars are no finer than the strategy's - check that the two \
                 feeds are not swapped"
            );
        }
        match shown {
            Shown::Enough => {}
            Shown::Nothing => {
                if let Some(total) = crate::logging::rate_limited(&BARS_WITHOUT_FEED) {
                    warn!(
                        instrument = instrument.index(),
                        %time,
                        period = ?bar.period,
                        total,
                        "the venue feed shows no trading over a strategy bar - orders are matched \
                         against the bar itself"
                    );
                }
            }
            Shown::Within { low, high } => {
                if let Some(total) = crate::logging::rate_limited(&BARS_BEYOND_FEED) {
                    warn!(
                        instrument = instrument.index(),
                        %time,
                        period = ?bar.period,
                        bar_low = %bar.low,
                        bar_high = %bar.high,
                        feed_low = %low,
                        feed_high = %high,
                        total,
                        "a strategy bar reached prices the venue feed never showed - the feed may \
                         have a gap inside the bar, where no order is matched"
                    );
                }
            }
        }
        Ok(())
    }

    /// How `bar` fits what the feed has shown of `instrument`, and starts the next bar of its
    /// timeframe. See [`judge`](Self::judge).
    fn fit(
        &mut self,
        instrument: InstrumentIndex,
        time: Timestamp,
        bar: &MarketBar,
    ) -> Result<Fit, VenueFeedError> {
        let Some(covered) = self.covered.get_mut(&instrument) else {
            return Ok(Fit::default());
        };
        let Some(period) = bar.period else {
            return Err(VenueFeedError::BarWithoutPeriod { instrument, time });
        };

        let no_finer = covered
            .longest_bar
            .filter(|longest| *longest >= period && !covered.reported_coarse);
        covered.reported_coarse |= no_finer.is_some();

        let shown = match covered.traded.iter_mut().find(|(of, _)| *of == period) {
            Some((_, range)) => match range.take() {
                // A bar that says nothing traded in it is one the feed is right to show nothing of.
                _ if bar.volume == Some(Decimal::ZERO) => Shown::Enough,
                None => Shown::Nothing,
                Some((low, high)) if bar.low < low || high < bar.high => {
                    Shown::Within { low, high }
                }
                Some(_) => Shown::Enough,
            },
            // The first bar of this timeframe: the feed may have begun inside it.
            None => {
                covered.traded.push((period, None));
                Shown::Enough
            }
        };
        Ok(Fit { no_finer, shown })
    }

    /// The error of a feed that was given and reached no venue, once the data has ended.
    pub(super) fn unused(&self) -> Option<VenueFeedError> {
        (self.supplied && self.covered.is_empty()).then_some(VenueFeedError::ReachedNoVenue {
            early: self.early,
            unlisted: self.unlisted,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panicking on a bad fixture is acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use rustrade_execution::market::{MarketSnapshot, MarketTrade};
    use rustrade_instrument::test_utils::logs::capture;

    const BTC: InstrumentIndex = InstrumentIndex(0);
    const HOUR: Duration = Duration::from_secs(3600);
    const SECOND: Duration = Duration::from_secs(1);

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).unwrap()
    }

    fn bar(low: Decimal, high: Decimal, period: Duration) -> MarketBar {
        MarketBar::new(low, high, low, high).with_period(period)
    }

    fn observed(bar: MarketBar) -> MarketObservation {
        MarketObservation::new(MarketSnapshot::from_last_price(Some(bar.close))).with_bar(Some(bar))
    }

    fn printed(price: Decimal) -> MarketObservation {
        MarketObservation::new(MarketSnapshot::from_last_price(Some(price)))
            .with_trade(Some(MarketTrade::new(price)))
    }

    /// A log whose feed has begun, and which has seen the strategy's first hourly bar.
    fn begun() -> VenueFeedLog {
        let mut log = VenueFeedLog::default();
        log.supply();
        log.record(BTC, &observed(bar(dec!(90), dec!(110), SECOND)), true);
        assert_eq!(
            log.fit(BTC, at(3600), &bar(dec!(1), dec!(999), HOUR)),
            Ok(Fit::default()),
            "the feed may have begun inside the first bar, so nothing is said of it"
        );
        log
    }

    #[test]
    fn an_event_at_the_session_start_is_kept_and_one_before_it_is_counted_out() {
        let mut log = VenueFeedLog::default();
        assert!(log.skips(at(9), at(10)));
        assert!(!log.skips(at(10), at(10)));
        assert_eq!(log.early, 1);
    }

    #[test]
    fn events_on_instruments_no_venue_lists_are_warned_about_once() {
        let mut log = VenueFeedLog::default();
        for (event, warned) in [(1, 1), (2, 0)] {
            let ((), logged) = capture(|| log.record(BTC, &printed(dec!(1)), false));
            assert_eq!(logged.len(), warned, "event {event}");
        }
        assert_eq!(log.unlisted, 2);
    }

    #[test]
    fn a_bar_is_compared_with_the_range_the_feed_traded_over_it() {
        let mut log = begun();
        log.record(BTC, &observed(bar(dec!(98), dec!(101), SECOND)), true);
        log.record(BTC, &printed(dec!(97)), true);
        log.record(BTC, &printed(dec!(103)), true);
        let shown = |log: &mut VenueFeedLog, low, high| {
            log.fit(BTC, at(7200), &bar(low, high, HOUR)).unwrap().shown
        };
        assert_eq!(shown(&mut log, dec!(97), dec!(103)), Shown::Enough);
        assert_eq!(
            shown(&mut log, dec!(97), dec!(103)),
            Shown::Nothing,
            "each bar starts afresh"
        );

        let within = Shown::Within {
            low: dec!(100),
            high: dec!(100),
        };
        for (low, high) in [(dec!(99), dec!(100)), (dec!(100), dec!(101))] {
            log.record(BTC, &printed(dec!(100)), true);
            assert_eq!(shown(&mut log, low, high), within);
        }
    }

    #[test]
    fn each_timeframe_the_strategy_reads_is_compared_on_its_own() {
        let mut log = begun();
        let minute = Duration::from_secs(60);
        let _ = log.fit(BTC, at(3600), &bar(dec!(100), dec!(100), minute));
        log.record(BTC, &printed(dec!(100)), true);

        for period in [minute, HOUR] {
            assert_eq!(
                log.fit(BTC, at(7200), &bar(dec!(100), dec!(100), period)),
                Ok(Fit::default()),
                "the bar before it at this instant did not use up what the feed showed"
            );
        }
    }

    #[test]
    fn a_bar_nothing_traded_in_and_quotes_alone_show_no_trading() {
        let mut log = begun();
        let quiet = bar(dec!(100), dec!(100), HOUR).with_volume(Some(Decimal::ZERO));
        assert_eq!(log.fit(BTC, at(7200), &quiet), Ok(Fit::default()));

        let quote =
            MarketObservation::new(MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), None));
        log.record(BTC, &quote, true);
        let fit = log.fit(BTC, at(7200), &bar(dec!(100), dec!(100), HOUR));
        assert_eq!(fit.unwrap().shown, Shown::Nothing);
    }

    #[test]
    fn bars_no_finer_than_the_strategys_are_reported_once() {
        for (feed, reported) in [
            (SECOND, None),
            (HOUR, Some(HOUR)),
            (HOUR * 2, Some(HOUR * 2)),
        ] {
            let mut log = VenueFeedLog::default();
            log.record(BTC, &observed(bar(dec!(90), dec!(110), feed)), true);
            log.record(BTC, &printed(dec!(100)), true);
            let strategy = bar(dec!(100), dec!(100), HOUR);
            assert_eq!(log.fit(BTC, at(1), &strategy).unwrap().no_finer, reported);
            assert_eq!(log.fit(BTC, at(2), &strategy).unwrap().no_finer, None);
        }
    }

    #[test]
    fn a_bar_with_no_period_is_refused_only_where_the_feed_reached_a_venue() {
        let bare = MarketBar::new(dec!(1), dec!(1), dec!(1), dec!(1));
        let mut log = begun();
        assert_eq!(
            log.fit(BTC, at(7200), &bare),
            Err(VenueFeedError::BarWithoutPeriod {
                instrument: BTC,
                time: at(7200)
            })
        );

        let other = InstrumentIndex(1);
        log.record(other, &printed(dec!(1)), false);
        assert!(!log.covers(other));
        assert_eq!(log.fit(other, at(7200), &bare), Ok(Fit::default()));
    }
}
