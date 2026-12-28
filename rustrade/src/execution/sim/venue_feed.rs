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

/// How many of the strategy's timeframes are followed at once on one instrument. Bars cut by volume
/// or by trade count each have a length of their own, so the list must not grow with the run.
const MAX_TIMEFRAMES: usize = 8;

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
    /// The strategy's bars on the instruments it has not.
    uncovered: fnv::FnvHashMap<InstrumentIndex, Uncovered>,
    /// How many steps after a [`SimStepper`](super::SimStepper)'s first showed the strategy
    /// something and had no venue events, before the first that had some.
    unfed_steps: u64,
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
    /// The instant of the feed's last trades, and the range they traded in.
    last_prints: Option<(Timestamp, Range)>,
    /// What the feed has traded at since the strategy's last bar of each period, for the
    /// [`MAX_TIMEFRAMES`] whose last bars are the latest.
    timeframes: Vec<Timeframe>,
}

/// The lowest and the highest price traded.
type Range = (Decimal, Decimal);

/// What the feed has traded at since the strategy's last bar of one period.
#[derive(Debug)]
struct Timeframe {
    period: Duration,
    /// The instant of that last bar.
    since: Timestamp,
    /// What traded at that very instant. A bar holds its opening instant and not its closing one,
    /// so this is part of a bar that begins there, and of no other.
    at_since: Option<Range>,
    /// `None` where the feed has shown no trading since.
    traded: Option<Range>,
}

impl Timeframe {
    /// What traded from `from` on, which is no earlier than `since`. Trading before it is
    /// included, but for what traded at `since`.
    fn traded_from(&self, from: Timestamp) -> Option<Range> {
        match self.at_since.filter(|_| from == self.since) {
            Some(opening) => Some(widened(self.traded, opening)),
            None => self.traded,
        }
    }
}

/// The strategy's bars on an instrument the feed has not yet covered.
#[derive(Debug)]
struct Uncovered {
    /// The instant of the first, which only an order seeded or sent before it could be matched
    /// against.
    first: Timestamp,
    /// How many came after it.
    later: u64,
}

/// `traded`, widened to hold `more`.
fn widened(traded: Option<Range>, more: Range) -> Range {
    traded.map_or(more, |(low, high)| (low.min(more.0), high.max(more.1)))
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

    /// Notes a step of a [`SimStepper`](super::SimStepper) to `time`: whether it is its `first`,
    /// whether it `shows` the strategy anything, and whether it is `fed` venue events.
    ///
    /// Counted for every instrument together, so one first fed a step after the others may go
    /// unreported: a lookup per event would cost a stepper that has no feed.
    pub(super) fn step(&mut self, time: Timestamp, first: bool, shows: bool, fed: bool) {
        if self.supplied {
            return;
        }
        if fed {
            self.supply();
            if self.unfed_steps > 0 {
                warn!(
                    %time,
                    steps = self.unfed_steps,
                    "the first venue events come after steps that had none - orders were matched \
                     against those steps' own events until now"
                );
            }
        } else if shows && !first {
            // Only an order seeded, or settled before it, could be matched against the first.
            self.unfed_steps += 1;
        }
    }

    /// Whether a feed was given.
    pub(super) fn is_supplied(&self) -> bool {
        self.supplied
    }

    /// Whether the feed has shown a trade on `instrument` that its venue took as evidence.
    #[cfg(test)]
    pub(super) fn has_prints(&self, instrument: InstrumentIndex) -> bool {
        self.covered
            .get(&instrument)
            .is_some_and(|covered| covered.last_prints.is_some())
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

    /// Records an event of the feed on `instrument` at `time` which `reached` a venue, or none.
    /// `takes_print` is whether the venue takes a trade in it as evidence for resting orders.
    pub(super) fn record(
        &mut self,
        instrument: InstrumentIndex,
        time: Timestamp,
        observation: &MarketObservation,
        reached: bool,
        takes_print: bool,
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
            Entry::Vacant(entry) => {
                if let Some(Uncovered { later: bars, .. }) = self.uncovered.remove(&instrument)
                    && bars > 0
                {
                    warn!(
                        instrument = instrument.index(),
                        %time,
                        bars,
                        "the venue feed begins on an instrument after the strategy's bars do - \
                         orders were matched against those bars themselves until now"
                    );
                }
                entry.insert(Covered::default())
            }
        };
        let bar = observation.bar;
        covered.longest_bar = covered.longest_bar.max(bar.and_then(|bar| bar.period));

        let print = observation
            .trade
            .filter(|_| takes_print)
            .map(|trade| (trade.price, trade.price));
        if let Some(print) = print {
            let at_once = covered.last_prints.filter(|(at, _)| *at == time);
            covered.last_prints = Some((time, widened(at_once.map(|(_, range)| range), print)));
        }

        if let Some(traded) = bar.map(|bar| (bar.low, bar.high)).or(print) {
            for timeframe in &mut covered.timeframes {
                timeframe.traded = Some(widened(timeframe.traded, traded));
            }
        }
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
                        "the venue feed has no trading to match resting orders against over a \
                         strategy bar - they are matched against the bar itself. Trades beside \
                         quotes count only under QueueModel::Displayed"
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
                         have a gap inside the bar, which the bar does not fill in"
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
            let bars = self.uncovered.entry(instrument).or_insert(Uncovered {
                first: time,
                later: 0,
            });
            if bars.first < time {
                bars.later += 1;
            }
            return Ok(Fit::default());
        };
        let Some(period) = bar.period else {
            return Err(VenueFeedError::BarWithoutPeriod { instrument, time });
        };

        let no_finer = covered
            .longest_bar
            .filter(|longest| *longest >= period && !covered.reported_coarse);
        covered.reported_coarse |= no_finer.is_some();

        let timeframes = &mut covered.timeframes;
        let own = timeframes.iter().position(|of| of.period == period);
        if own.is_some_and(|own| timeframes[own].since == time) {
            // The same bar again, which the venues leave out.
            return Ok(Fit {
                no_finer,
                shown: Shown::Enough,
            });
        }

        // The bar began where its period says, or where the last of its period ended if that is
        // later: a bar cut short by its session is still labelled a whole period long.
        let began = time
            .checked_sub(period)
            .ok()
            .max(own.map(|own| timeframes[own].since));
        // The latest bar of any period to end by then, so that what the feed has traded at since
        // covers this one. Bars of varying length, such as months, need no entry of their own.
        let traded = began.and_then(|began| {
            timeframes
                .iter()
                .filter(|of| of.since <= began)
                .max_by_key(|of| of.since)
                .map(|of| of.traded_from(began))
        });
        let shown = match traded {
            // A bar that says nothing traded in it is one the feed is right to show nothing of.
            _ if bar.volume == Some(Decimal::ZERO) => Shown::Enough,
            // No bar ended before this one began: the feed may have begun inside it.
            None => Shown::Enough,
            Some(None) => Shown::Nothing,
            Some(Some((low, high))) if bar.low < low || high < bar.high => {
                Shown::Within { low, high }
            }
            Some(Some(_)) => Shown::Enough,
        };

        let next = Timeframe {
            period,
            since: time,
            at_since: covered
                .last_prints
                .filter(|(at, _)| *at == time)
                .map(|(_, range)| range),
            traded: None,
        };
        let replaced = own.or_else(|| {
            // The timeframe whose last bar is the oldest.
            (timeframes.len() == MAX_TIMEFRAMES)
                .then(|| (0..timeframes.len()).min_by_key(|&of| timeframes[of].since))?
        });
        match replaced {
            Some(replaced) => timeframes[replaced] = next,
            None => timeframes.push(next),
        }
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

    /// Records an event of the feed at `secs`, on a venue that takes its prints as evidence.
    fn fed(log: &mut VenueFeedLog, secs: i64, observation: MarketObservation) {
        log.record(BTC, at(secs), &observation, true, true);
    }

    /// What the feed showed over the strategy's bar of `period`, from 100 to 100, at `secs`.
    fn shown(log: &mut VenueFeedLog, secs: i64, period: Duration) -> Shown {
        let bar = bar(dec!(100), dec!(100), period);
        log.fit(BTC, at(secs), &bar).unwrap().shown
    }

    /// A log whose feed has begun, and which has seen the strategy's first hourly bar.
    fn begun() -> VenueFeedLog {
        let mut log = VenueFeedLog::default();
        log.supply();
        fed(&mut log, 1, observed(bar(dec!(90), dec!(110), SECOND)));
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
            let ((), logged) =
                capture(|| log.record(BTC, at(event), &printed(dec!(1)), false, true));
            assert_eq!(logged.len(), warned, "event {event}");
        }
        assert_eq!(log.unlisted, 2);
    }

    #[test]
    fn a_bar_is_compared_with_the_range_the_feed_traded_over_it() {
        let mut log = begun();
        fed(&mut log, 3601, observed(bar(dec!(98), dec!(101), SECOND)));
        fed(&mut log, 3602, printed(dec!(97)));
        fed(&mut log, 3603, printed(dec!(103)));
        let mut hour = 1;
        let mut shown = |log: &mut VenueFeedLog, low, high| {
            hour += 1;
            let bar = bar(low, high, HOUR);
            log.fit(BTC, at(hour * 3600), &bar).unwrap().shown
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
        for (at, low, high) in [
            (3 * 3600 + 1, dec!(99), dec!(100)),
            (4 * 3600 + 1, dec!(100), dec!(101)),
        ] {
            fed(&mut log, at, printed(dec!(100)));
            assert_eq!(shown(&mut log, low, high), within);
        }
    }

    #[test]
    fn each_timeframe_the_strategy_reads_is_compared_on_its_own() {
        let mut log = begun();
        let minute = Duration::from_secs(60);
        assert_eq!(shown(&mut log, 3600, minute), Shown::Enough);
        fed(&mut log, 3630, printed(dec!(100)));

        assert_eq!(shown(&mut log, 3660, minute), Shown::Enough);
        assert_eq!(shown(&mut log, 3720, minute), Shown::Nothing);
        assert_eq!(
            shown(&mut log, 7200, HOUR),
            Shown::Enough,
            "the minutes did not use up what the feed showed"
        );
    }

    /// Bars cut by volume each have a length of their own, and calendar months a few.
    #[test]
    fn bars_of_varying_length_are_compared_from_where_the_last_one_ended() {
        let day = 24 * 3600;
        for lengths in [vec![31 * day, 28 * day, 31 * day], (60..100).collect()] {
            let mut log = begun();
            let mut time = 3600;
            for (index, length) in lengths.into_iter().enumerate() {
                let fed_over_it = index % 3 != 2;
                if fed_over_it {
                    fed(&mut log, time + 1, printed(dec!(100)));
                }
                time += length;
                let expected = if fed_over_it {
                    Shown::Enough
                } else {
                    Shown::Nothing
                };
                let period = Duration::from_secs(length.unsigned_abs());
                assert_eq!(shown(&mut log, time, period), expected, "bar {index}");
            }
            assert!(log.covered[&BTC].timeframes.len() <= MAX_TIMEFRAMES);
        }
    }

    /// The timeframe dropped for a new one is the one whose last bar is the oldest.
    #[test]
    fn a_timeframe_still_read_is_kept_when_others_are_dropped() {
        let mut log = begun();
        for index in 1..=20 {
            let time = 3600 + index * 3600;
            // Began at no earlier bar's end.
            shown(
                &mut log,
                time - 7,
                Duration::from_secs(60 + index.unsigned_abs()),
            );
            assert_eq!(shown(&mut log, time, HOUR), Shown::Nothing, "hour {index}");
        }
        assert_eq!(log.covered[&BTC].timeframes.len(), MAX_TIMEFRAMES);
    }

    /// A bar holds its opening instant and not its closing one.
    #[test]
    fn a_trade_at_the_instant_a_bar_ends_is_the_next_bar_s() {
        let mut log = begun();
        fed(&mut log, 7200, printed(dec!(99)));
        fed(&mut log, 7200, printed(dec!(101)));
        shown(&mut log, 7200, HOUR);
        let next = bar(dec!(99), dec!(101), HOUR);
        assert_eq!(log.fit(BTC, at(10_800), &next), Ok(Fit::default()));

        fed(&mut log, 10_801, printed(dec!(100)));
        shown(&mut log, 14_400, HOUR);
        assert_eq!(shown(&mut log, 18_000, HOUR), Shown::Nothing);
    }

    /// Nor is it a bar's that begins later, as the first of a session does.
    #[test]
    fn a_trade_at_the_last_close_is_not_a_later_bar_s() {
        let mut log = begun();
        fed(&mut log, 7200, printed(dec!(90)));
        shown(&mut log, 7200, HOUR);
        assert_eq!(shown(&mut log, 14_400, HOUR), Shown::Nothing);
    }

    /// Bars labelled from their first trade to their last end before the next begins.
    #[test]
    fn bars_of_varying_length_that_do_not_touch_are_compared() {
        let mut log = begun();
        for index in 1..=20_i64 {
            let time = 3600 + index * 100;
            let period = Duration::from_secs(40 + index.unsigned_abs());
            assert_eq!(shown(&mut log, time, period), Shown::Nothing, "bar {index}");
        }
        fed(&mut log, 5650, printed(dec!(100)));
        assert_eq!(
            shown(&mut log, 5700, Duration::from_secs(90)),
            Shown::Enough
        );
    }

    /// A bar whose label begins inside the one before it begins where that one ended.
    #[test]
    fn a_bar_cut_short_by_its_session_is_compared_from_the_last_one_s_end() {
        let mut log = begun();
        shown(&mut log, 3000 + 3600, Duration::from_secs(1800));
        shown(&mut log, 7200, HOUR);
        fed(&mut log, 7300, printed(dec!(90)));
        assert_eq!(
            shown(&mut log, 9000, HOUR),
            Shown::Within {
                low: dec!(90),
                high: dec!(90),
            }
        );
        assert_eq!(shown(&mut log, 10_800, HOUR), Shown::Nothing);
    }

    /// The first step is not counted, as no order comes before it, nor one that shows nothing.
    #[test]
    fn venue_events_first_given_after_steps_without_them_are_reported_once() {
        let mut log = VenueFeedLog::default();
        let mut step = |secs, first, shows, fed| {
            let ((), logged) = capture(|| log.step(at(secs), first, shows, fed));
            logged
                .iter()
                .flat_map(|event| event.fields.clone())
                .filter(|(name, _)| *name == "steps")
                .map(|(_, steps)| steps)
                .collect::<Vec<_>>()
        };
        assert!(step(1, true, true, false).is_empty());
        assert!(step(2, false, true, false).is_empty());
        assert!(step(3, false, false, false).is_empty());
        assert!(step(4, false, true, false).is_empty());
        assert_eq!(step(5, false, true, true), ["2"]);
        assert!(step(6, false, true, false).is_empty());
        assert!(step(7, false, true, true).is_empty());

        let mut fed_from_the_second = VenueFeedLog::default();
        let ((), logged) = capture(|| {
            fed_from_the_second.step(at(1), true, true, false);
            fed_from_the_second.step(at(2), false, true, true);
        });
        assert!(logged.is_empty());
    }

    #[test]
    fn a_bar_delivered_again_is_not_compared_again() {
        let mut log = begun();
        fed(&mut log, 3601, printed(dec!(100)));
        assert_eq!(shown(&mut log, 7200, HOUR), Shown::Enough);
        assert_eq!(shown(&mut log, 7200, HOUR), Shown::Enough);
        assert_eq!(shown(&mut log, 10_800, HOUR), Shown::Nothing);
    }

    #[test]
    fn a_bar_nothing_traded_in_is_not_missed() {
        let mut log = begun();
        let quiet = bar(dec!(100), dec!(100), HOUR).with_volume(Some(Decimal::ZERO));
        assert_eq!(log.fit(BTC, at(7200), &quiet), Ok(Fit::default()));
        assert_eq!(shown(&mut log, 10_800, HOUR), Shown::Nothing);
    }

    #[test]
    fn quotes_and_trades_the_venue_does_not_take_are_not_trading() {
        let mut log = begun();
        let quote =
            MarketObservation::new(MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), None));
        fed(&mut log, 3601, quote);
        log.record(BTC, at(3602), &printed(dec!(100)), true, false);
        log.record(BTC, at(7200), &printed(dec!(100)), true, false);
        assert_eq!(shown(&mut log, 7200, HOUR), Shown::Nothing);
        assert_eq!(shown(&mut log, 10_800, HOUR), Shown::Nothing);
    }

    /// Orders were matched against the strategy's bars until the feed began. The first bar is not
    /// counted: only an order seeded or sent before it could be matched against it.
    #[test]
    fn a_feed_that_begins_after_the_strategy_s_bars_is_reported_once() {
        let minute = Duration::from_secs(60);
        for (bars, reported) in [
            (vec![], vec![]),
            (vec![60, 60], vec![]),
            (vec![60, 120, 180], vec!["2".to_string()]),
        ] {
            let mut log = VenueFeedLog::default();
            for secs in bars {
                assert_eq!(shown(&mut log, secs, minute), Shown::Enough);
            }
            let ((), logged) = capture(|| {
                fed(&mut log, 190, printed(dec!(100)));
                fed(&mut log, 191, printed(dec!(100)));
            });
            let counts = logged
                .iter()
                .flat_map(|event| &event.fields)
                .filter(|(name, _)| *name == "bars")
                .map(|(_, count)| count.clone())
                .collect::<Vec<_>>();
            assert_eq!(counts, reported);
            assert_eq!(logged.len(), reported.len());
        }
    }

    #[test]
    fn bars_no_finer_than_the_strategys_are_reported_once() {
        for (feed, reported) in [
            (SECOND, None),
            (HOUR, Some(HOUR)),
            (HOUR * 2, Some(HOUR * 2)),
        ] {
            let mut log = VenueFeedLog::default();
            fed(&mut log, 0, observed(bar(dec!(90), dec!(110), feed)));
            fed(&mut log, 0, printed(dec!(100)));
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
        log.record(other, at(7200), &printed(dec!(1)), false, true);
        assert_eq!(log.fit(other, at(7200), &bare), Ok(Fit::default()));
    }
}
