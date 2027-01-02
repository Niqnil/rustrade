//! What a taker pays for its share of recent volume, and the most of it that fills: the
//! measurements behind [`MarketImpactConfig`], and the price and quantity they give.

use super::{SimulatedVenue, Throttled, VenueRegime, same_timeframe, session};
use crate::{
    fill::MarketOrderTiming,
    impact::MarketImpactConfig,
    market::{MarketBar, MarketObservation},
    slippage::RATE_DECIMAL_PLACES,
};
use fnv::{FnvHashMap, FnvHashSet};
use jiff::Timestamp;
use rust_decimal::{
    Decimal,
    prelude::{FromPrimitive, ToPrimitive},
};
use rustrade_instrument::{Side, instrument::name::InstrumentNameExchange};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, fmt, time::Duration};
use thiserror::Error;
use tracing::warn;

/// How many steps a window moves in. Enough that the volatility of a full window is good to about
/// a twentieth, and few enough that the bounce between bid and ask, which adds to every step's
/// move, does not swamp it.
const STEPS: u32 = 240;

/// A full window of fewer steps than this has too few moves for a good volatility.
const FEW_STEPS: usize = 20;

/// The fewest steps a window holds: one move says nothing of how moves vary.
const MIN_STEPS: usize = 2;

/// The decimal places volumes are kept to, more than any venue's quantity step has. Rounded so that
/// the totals, kept by adding what enters and subtracting what leaves, stay exact.
const VOLUME_PLACES: u32 = 12;

/// The decimal places a step's move and its square are kept to, for the same reason.
const MOVE_PLACES: u32 = 18;

/// The highest cost charged, as a fraction of the price: a million times it. Only there so that no
/// measured volatility makes a price overflow.
const MAX_COST: f64 = 1e6;

/// A venue's [`MarketImpactConfig`], with what it has measured of each instrument.
#[derive(Debug, Clone)]
pub(super) struct Impact {
    config: MarketImpactConfig,
    /// The trading time of one step: a [`STEPS`]th of the window.
    step: Duration,
    windows: FnvHashMap<InstrumentNameExchange, ImpactWindow>,
    /// Why the last observation of an instrument that could not be counted could not. Said in the
    /// rejections, and not part of a snapshot.
    uncounted: FnvHashMap<InstrumentNameExchange, Uncounted>,
    /// The instruments whose full window has been warned of as holding few steps. Not part of a
    /// snapshot.
    warned_few: FnvHashSet<InstrumentNameExchange>,
    /// How many of the venue's own trades paid no impact because their window was not full. What
    /// its warning is rate-limited by. Not part of a snapshot.
    unmeasured: Throttled,
    /// For an instrument given a history, the latest trade of it, or of the window before it. One
    /// told up to then is counted already. Not part of a snapshot.
    history_trades: FnvHashMap<InstrumentNameExchange, Timestamp>,
}

/// Why a [`SimulatedVenue`] refused the market history it was given: see
/// [`SimulatedVenue::with_market_history`].
///
/// `#[non_exhaustive]`: a later check adds a variant without a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum MarketHistoryError {
    /// The venue is not [`VenueRegime::MarketDriven`]. With no market feed its window would never
    /// move on from the history.
    #[error("market history was given to a request-priced venue, which has no market feed")]
    NoMarketFeed,
    /// The venue keeps no window for the history to fill.
    #[error(
        "market history is counted only by a venue whose MockExecutionConfig::market_impact is set"
    )]
    NoMarketImpact,
    /// The venue does not list the instrument.
    #[error("market history of {0}, which the venue does not list")]
    UnknownInstrument(InstrumentNameExchange),
    /// An instrument's history is not in order of time.
    #[error(
        "the market history of {instrument} must be ascending by time, but what is stamped {time} \
         follows what is stamped {previous}"
    )]
    NotAscending {
        instrument: InstrumentNameExchange,
        time: Timestamp,
        previous: Timestamp,
    },
    /// The history reaches into the session, so the venue would price orders by what had not
    /// traded yet.
    #[error(
        "the market history of {instrument} reaches {time}, into the session that starts at \
         {start}: a bar must have ended by the start, and a trade must be from before it"
    )]
    IntoSession {
        instrument: InstrumentNameExchange,
        time: Timestamp,
        start: Timestamp,
    },
}

/// What a bar or a trade lacks that the window needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Uncounted {
    BarWithoutPeriod,
    BarWithoutVolume,
    TradeWithoutSize,
}

impl fmt::Display for Uncounted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BarWithoutPeriod => "a bar that states no period",
            Self::BarWithoutVolume => "a bar that states no volume",
            Self::TradeWithoutSize => "a trade that states no size",
        })
    }
}

/// What a full window measured of an instrument, as of now.
#[derive(Debug, Clone, Copy)]
struct Measured {
    /// Above zero.
    volume: Decimal,
    volatility: f64,
    taken: Taken,
}

/// Which of an instrument's data a taker's size is measured against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VolumeAsOf {
    /// All that was counted so far.
    Now,
    /// What was counted when the last bar was. For an order held for the next one: that bar may
    /// open before trades counted since.
    LastBar,
}

/// What the size of a taker on one side of an instrument costs, by one measurement.
#[derive(Debug, Clone, Copy)]
pub(super) struct SizeCost {
    config: MarketImpactConfig,
    measured: Measured,
    side: Side,
}

impl SizeCost {
    /// `price` moved against a taker for `quantity`, by what its share of the volume costs.
    pub(super) fn charged(&self, quantity: Decimal, price: Decimal) -> Decimal {
        let volume = as_f64(self.measured.volume);
        let before = self.measured.taken.on(self.side);
        let average = average_power(
            as_f64(before) / volume,
            as_f64(before.saturating_add(quantity)) / volume,
            as_f64(self.config.exponent()),
        );
        let cost = as_f64(self.config.coefficient()) * self.measured.volatility * average;
        // Rounded as a slippage rate is, so a price does not carry every digit of a root.
        let cost = Decimal::from_f64(cost.min(MAX_COST))
            .unwrap_or_default()
            .round_dp(RATE_DECIMAL_PLACES);
        moved_against(self.side, price, cost)
    }
}

/// What this account's takers took, by the side they traded.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
struct Taken {
    bought: Decimal,
    sold: Decimal,
}

impl Taken {
    fn on(&self, side: Side) -> Decimal {
        match side {
            Side::Buy => self.bought,
            Side::Sell => self.sold,
        }
    }

    fn add(&mut self, side: Side, quantity: Decimal) {
        let taken = match side {
            Side::Buy => &mut self.bought,
            Side::Sell => &mut self.sold,
        };
        *taken = taken.saturating_add(quantity);
    }
}

impl Impact {
    pub(super) fn new(config: MarketImpactConfig) -> Self {
        Self {
            config,
            step: (config.window() / STEPS).max(Duration::from_nanos(1)),
            windows: FnvHashMap::default(),
            uncounted: FnvHashMap::default(),
            warned_few: FnvHashSet::default(),
            unmeasured: Throttled::default(),
            history_trades: FnvHashMap::default(),
        }
    }

    pub(super) fn windows(&self) -> &FnvHashMap<InstrumentNameExchange, ImpactWindow> {
        &self.windows
    }

    /// Takes up the windows a snapshot holds.
    pub(super) fn restore(&mut self, windows: Vec<(InstrumentNameExchange, ImpactWindow)>) {
        self.windows = windows.into_iter().collect();
    }

    /// Puts `window`, restated by a split, in place of `instrument`'s.
    pub(super) fn replace(&mut self, instrument: &InstrumentNameExchange, window: ImpactWindow) {
        self.windows.insert(instrument.clone(), window);
    }

    /// Takes back a split of `ratio` from `instrument`'s window.
    pub(super) fn undo_split(&mut self, instrument: &InstrumentNameExchange, ratio: Decimal) {
        if let Some(window) = self.windows.get_mut(instrument) {
            window.undo_split(ratio);
        }
    }

    /// Counts what `observation` of `instrument` says traded, if it is a bar or a trade. Its market
    /// was at `as_of`, and its bar, if any, began at `began`, which is `None` for a bar that does
    /// not say.
    fn observe(
        &mut self,
        instrument: &InstrumentNameExchange,
        observation: &MarketObservation,
        began: Option<Timestamp>,
        as_of: Timestamp,
    ) {
        let traded = match (observation.bar, observation.trade) {
            (Some(bar), _) => Traded::of_bar(bar, began, as_of),
            (None, Some(_))
                if self
                    .history_trades
                    .get(instrument)
                    .is_some_and(|last| as_of <= *last) =>
            {
                return;
            }
            (None, Some(trade)) => match trade.size.filter(|size| *size > Decimal::ZERO) {
                Some(size) => Ok(Traded::Trade {
                    price: trade.price,
                    size,
                }),
                None => Err(Uncounted::TradeWithoutSize),
            },
            (None, None) => return,
        };
        let traded = match traded {
            Ok(traded) => traded,
            Err(reason) => {
                // Looked up before it is entered, so the name is cloned only the first time.
                match self.uncounted.get_mut(instrument) {
                    Some(last) => *last = reason,
                    None => {
                        self.uncounted.insert(instrument.clone(), reason);
                    }
                }
                return;
            }
        };
        if !self.windows.contains_key(instrument) {
            self.windows
                .insert(instrument.clone(), ImpactWindow::default());
        }
        let Some(window) = self.windows.get_mut(instrument) else {
            unreachable!("entered above");
        };
        let length = self.config.window();
        window.record(traded, as_of, self.step, length);

        let steps = window.steps.len();
        if steps < FEW_STEPS && window.is_full(length) && !self.warned_few.contains(instrument) {
            self.warned_few.insert(instrument.clone());
            warn!(
                instrument = %instrument,
                window = ?length,
                steps,
                "SimulatedVenue measures market impact over a window that is full with only \
                 {steps} steps of data, too few for a good volatility: lengthen \
                 MarketImpactConfig's window, or feed finer data. Warned once an instrument"
            );
        }
    }

    /// The last trading counted for `instrument`, and the trades of the step under way.
    fn counted_to(&self, instrument: &InstrumentNameExchange) -> (Option<Last>, Option<Trades>) {
        self.windows
            .get(instrument)
            .map_or((None, None), |window| (window.last, window.trades))
    }

    /// Where the last trading counted for `instrument` ended, if it was a bar of the timeframe one
    /// of `period` is of.
    fn bar_before(
        &self,
        instrument: &InstrumentNameExchange,
        period: Duration,
    ) -> Option<Timestamp> {
        let last = self.windows.get(instrument)?.last?;
        last.period
            .is_some_and(|counted| same_timeframe(counted, period))
            .then_some(last.ended)
    }

    /// Takes the trades of `instrument` up to `time` as counted, whatever delivers them again.
    fn trades_counted_to(&mut self, instrument: &InstrumentNameExchange, time: Timestamp) {
        let counted = self
            .history_trades
            .entry(instrument.clone())
            .or_insert(time);
        // A history may end before the one given before it, or before what a restored window holds.
        *counted = time.max(*counted);
    }

    /// Remembers what `instrument`'s window counts now as what it did at the last bar.
    fn mark_bar(&mut self, instrument: &InstrumentNameExchange) {
        if let Some(window) = self.windows.get_mut(instrument) {
            window.mark_bar();
        }
    }

    /// What `instrument`'s full window measures, or measured `as_of` an earlier instant, or why it
    /// measures nothing. What the account took is as of now either way.
    fn measure(
        &self,
        instrument: &InstrumentNameExchange,
        as_of: VolumeAsOf,
    ) -> Result<Measured, String> {
        let length = self.config.window();
        let window = self.windows.get(instrument);
        let counted = window
            .and_then(|window| match as_of {
                VolumeAsOf::Now => Some(window.counted()),
                VolumeAsOf::LastBar => window.at_bar.map(|at_bar| at_bar.counted),
            })
            .unwrap_or_default();
        if let Some(window) = window.filter(|_| counted.is_full(length)) {
            if counted.volume <= Decimal::ZERO {
                return Err(format!(
                    "nothing traded in {instrument} over the last {:?} of trading time, which \
                     MockExecutionConfig::market_impact takes an order's share of",
                    counted.covered
                ));
            }
            return Ok(Measured {
                volume: counted.volume,
                volatility: as_f64(counted.variance).max(0.0).sqrt(),
                taken: window.taken,
            });
        }
        let Counted { covered, steps, .. } = counted;
        let when = match as_of {
            VolumeAsOf::Now => "has",
            VolumeAsOf::LastBar => "had, when the last bar before it ended,",
        };
        let uncounted = self
            .uncounted
            .get(instrument)
            .map(|reason| format!(", and last left out {reason}"))
            .unwrap_or_default();
        Err(format!(
            "MockExecutionConfig::market_impact needs {length:?} of {instrument}'s trading time, \
             in at least {MIN_STEPS} steps, before an order takes, and {when} {covered:?} in \
             {steps}{uncounted}"
        ))
    }

    fn take(&mut self, instrument: &InstrumentNameExchange, side: Side, quantity: Decimal) {
        if let Some(window) = self.windows.get_mut(instrument) {
            window.take(side, quantity);
        }
    }
}

/// `value` as a float. Every [`Decimal`] has one.
fn as_f64(value: Decimal) -> f64 {
    value.to_f64().unwrap_or_default()
}

/// `price` moved against an order on `side` by `cost`, a fraction of it at or above zero: a buy
/// pays `1 + cost` times it, and a sell gets it divided by as much, which no cost takes below zero.
/// The other way round for a price below zero, where the larger number is the lower price.
fn moved_against(side: Side, price: Decimal, cost: Decimal) -> Decimal {
    if cost.is_zero() {
        return price;
    }
    let factor = Decimal::ONE + cost;
    match (side == Side::Buy) == (price >= Decimal::ZERO) {
        true => price.saturating_mul(factor),
        false => price * (Decimal::ONE / factor).round_dp(RATE_DECIMAL_PLACES),
    }
}

/// The average of `share ^ exponent` from a share of `start` to one of `end`.
fn average_power(start: f64, end: f64, exponent: f64) -> f64 {
    // A square root is exact to the last digit on every platform, and a power need not be.
    let power = |share: f64| match exponent == 0.5 {
        true => share.sqrt(),
        false => share.powf(exponent),
    };
    let (width, middle) = (end - start, start + (end - start) / 2.0);
    // Over so short a part of the curve, the difference below would lose its digits, and the curve
    // is straight to within a billionth.
    if width <= middle * 1e-4 {
        return power(middle);
    }
    (end * power(end) - start * power(start)) / ((exponent + 1.0) * width)
}

/// One bar or one trade, with all the window needs of it.
#[derive(Debug, Clone, Copy)]
enum Traded {
    Bar {
        bar: MarketBar,
        period: Duration,
        began: Timestamp,
        volume: Decimal,
    },
    Trade {
        price: Decimal,
        size: Decimal,
    },
}

impl Traded {
    fn of_bar(
        bar: MarketBar,
        began: Option<Timestamp>,
        ended: Timestamp,
    ) -> Result<Self, Uncounted> {
        let (Some(period), Some(began)) = (
            bar.period.filter(|period| !period.is_zero()),
            began.filter(|began| *began < ended),
        ) else {
            return Err(Uncounted::BarWithoutPeriod);
        };
        let volume = bar
            .volume
            .filter(|volume| *volume >= Decimal::ZERO)
            .ok_or(Uncounted::BarWithoutVolume)?;
        Ok(Self::Bar {
            bar,
            period,
            began,
            volume,
        })
    }
}

/// One instrument's volume and volatility over a trailing window of trading time, and what this
/// account's takers took of it.
///
/// Holds the fewest of the latest steps that cover the window, and at least [`MIN_STEPS`], so a
/// full window may cover up to one step more than its length. The totals are of the steps held,
/// and are rebuilt when a snapshot is read.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(from = "ImpactWindowRepr", into = "ImpactWindowRepr")]
pub(super) struct ImpactWindow {
    /// Oldest first.
    steps: VecDeque<Step>,
    /// The bars since the last step, which do not cover one yet.
    building: Option<Building>,
    /// The trades of the step under way, on a feed of trades.
    trades: Option<Trades>,
    /// The last trading counted.
    last: Option<Last>,
    /// How many of `steps`, from the front, the last split restated.
    restated: usize,
    /// What was counted when the last bar was, on a venue that holds orders for the next one.
    at_bar: Option<AtBar>,

    covered: Duration,
    volume: Decimal,
    /// The sum of the squares of the steps' moves.
    variance: Decimal,
    taken: Taken,
}

/// What a snapshot holds of an [`ImpactWindow`].
#[derive(Debug, Clone, Deserialize, Serialize)]
struct ImpactWindowRepr {
    steps: VecDeque<Step>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    building: Option<Building>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trades: Option<Trades>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<Last>,
    #[serde(default)]
    restated: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    at_bar: Option<AtBar>,
}

impl From<ImpactWindowRepr> for ImpactWindow {
    fn from(repr: ImpactWindowRepr) -> Self {
        let ImpactWindowRepr {
            steps,
            building,
            trades,
            last,
            restated,
            at_bar,
        } = repr;
        let mut window = Self {
            restated: restated.min(steps.len()),
            steps,
            building,
            trades,
            last,
            at_bar,
            ..Self::default()
        };
        window.total();
        window
    }
}

impl From<ImpactWindow> for ImpactWindowRepr {
    fn from(window: ImpactWindow) -> Self {
        Self {
            steps: window.steps,
            building: window.building,
            trades: window.trades,
            last: window.last,
            restated: window.restated,
            at_bar: window.at_bar,
        }
    }
}

/// The totals of a window's steps at one instant.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
struct Counted {
    steps: usize,
    covered: Duration,
    volume: Decimal,
    variance: Decimal,
}

impl Counted {
    fn is_full(&self, length: Duration) -> bool {
        self.steps >= MIN_STEPS && self.covered >= length
    }
}

/// What a window counted when the last bar was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct AtBar {
    counted: Counted,
    /// How much of its volume the last split restated.
    restated: Decimal,
}

/// One step of a window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct Step {
    covered: Duration,
    volume: Decimal,
    /// The square of the price's move over it, as a fraction.
    variance: Decimal,
    /// What was taken after it was counted, and before the next was.
    taken: Taken,
}

/// Trading that does not cover a step yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct Building {
    covered: Duration,
    volume: Decimal,
    /// The price at its end over the last one counted before it.
    growth: Decimal,
}

/// The trades of one step under way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct Trades {
    from: Timestamp,
    until: Timestamp,
    first: Decimal,
    last: Decimal,
    last_at: Timestamp,
    volume: Decimal,
}

/// The end of the last trading counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct Last {
    ended: Timestamp,
    /// The price there, or `None` if a split has changed what it means since.
    close: Option<Decimal>,
    /// The period of the bar it was, or `None` for trades.
    period: Option<Duration>,
}

impl ImpactWindow {
    fn counted(&self) -> Counted {
        Counted {
            steps: self.steps.len(),
            covered: self.covered,
            volume: self.volume,
            variance: self.variance,
        }
    }

    fn is_full(&self, length: Duration) -> bool {
        self.counted().is_full(length)
    }

    fn mark_bar(&mut self) {
        let restated = self.steps.iter().take(self.restated);
        self.at_bar = Some(AtBar {
            counted: self.counted(),
            restated: restated.map(|step| step.volume).sum(),
        });
    }

    /// Counts `traded`, which ended, or happened, at `at`, unless it repeats trading counted
    /// already. A bar begins no earlier than the last one of its timeframe ended: see
    /// [`observe_volume`](SimulatedVenue::observe_volume).
    fn record(&mut self, traded: Traded, at: Timestamp, step: Duration, length: Duration) {
        match traded {
            Traded::Trade { price, size } => self.record_trade(price, size, at, step, length),
            Traded::Bar {
                bar,
                period,
                began,
                volume,
            } => {
                // A bar holds its opening instant, so a trade there is one of its own.
                if let Some(trades) = self.trades {
                    if began <= trades.last_at {
                        return;
                    }
                    self.close_trades(trades.until.min(began), step, length);
                }
                if self.last.is_some_and(|last| began < last.ended) {
                    return;
                }
                self.count(Span {
                    began,
                    ended: at,
                    open: bar.open,
                    close: bar.close,
                    volume,
                    period: Some(period),
                });
                self.complete(step, length);
            }
        }
    }

    fn record_trade(
        &mut self,
        price: Decimal,
        size: Decimal,
        at: Timestamp,
        step: Duration,
        length: Duration,
    ) {
        if self.last.is_some_and(|last| at < last.ended) {
            return;
        }
        if let Some(trades) = &mut self.trades {
            if at < trades.until {
                if at >= trades.from {
                    trades.volume = trades.volume.saturating_add(size);
                    if at >= trades.last_at {
                        (trades.last, trades.last_at) = (price, at);
                    }
                }
                return;
            }
            let until = trades.until;
            self.close_trades(until, step, length);
        }
        let Some((from, until)) = step_holding(at, step) else {
            return;
        };
        self.trades = Some(Trades {
            from: self.last.map_or(from, |last| last.ended.max(from)),
            until,
            first: price,
            last: price,
            last_at: at,
            volume: size,
        });
    }

    /// Counts the trades of the step under way, if any, as the trading up to `until`.
    fn close_trades(&mut self, until: Timestamp, step: Duration, length: Duration) {
        let Some(trades) = self.trades.take() else {
            return;
        };
        self.count(Span {
            began: trades.from,
            ended: until,
            open: trades.first,
            close: trades.last,
            volume: trades.volume,
            period: None,
        });
        self.complete(step, length);
    }

    /// Adds `span` to what is building towards a step.
    fn count(&mut self, span: Span) {
        // Across a gap too, such as a night or a minute nothing traded in: where each step holds
        // one trade, the moves between them are the only ones there are.
        let from = self.last.and_then(|last| last.close).unwrap_or(span.open);
        self.last = Some(Last {
            ended: span.ended,
            close: Some(span.close),
            period: span.period,
        });
        let building = self.building.get_or_insert(Building {
            covered: Duration::ZERO,
            volume: Decimal::ZERO,
            growth: Decimal::ONE,
        });
        building.covered += between(span.began, span.ended);
        building.volume = building
            .volume
            .saturating_add(span.volume.round_dp(VOLUME_PLACES));
        building.growth = growth(from, span.close)
            .and_then(|growth| growth.checked_mul(building.growth))
            .map_or(building.growth, |growth| growth.round_dp(MOVE_PLACES));
    }

    /// Makes what is building a step, if it covers one, and lets go of the steps the window no
    /// longer needs.
    fn complete(&mut self, step: Duration, length: Duration) {
        if self.building.is_none_or(|building| building.covered < step) {
            return;
        }
        self.seal();
        while self.steps.len() > MIN_STEPS
            && self
                .steps
                .front()
                .is_some_and(|oldest| self.covered - oldest.covered >= length)
        {
            let Some(oldest) = self.steps.pop_front() else {
                unreachable!("the window holds more than {MIN_STEPS} steps");
            };
            self.covered -= oldest.covered;
            self.volume -= oldest.volume;
            self.variance -= oldest.variance;
            self.taken.bought -= oldest.taken.bought;
            self.taken.sold -= oldest.taken.sold;
            self.restated = self.restated.saturating_sub(1);
        }
    }

    /// Makes what is building a step, whatever it covers.
    fn seal(&mut self) {
        let Some(building) = self.building.take() else {
            return;
        };
        let moved = building.growth - Decimal::ONE;
        let step = Step {
            covered: building.covered,
            volume: building.volume,
            variance: moved
                .checked_mul(moved)
                .unwrap_or_default()
                .round_dp(MOVE_PLACES),
            taken: Taken::default(),
        };
        self.covered += step.covered;
        self.volume = self.volume.saturating_add(step.volume);
        self.variance = self.variance.saturating_add(step.variance);
        self.steps.push_back(step);
    }

    /// Counts `quantity` as taken on `side` since the last step. Before the first there is nothing
    /// to count it with.
    fn take(&mut self, side: Side, quantity: Decimal) {
        if let Some(step) = self.steps.back_mut() {
            let quantity = quantity.round_dp(VOLUME_PLACES);
            step.taken.add(side, quantity);
            self.taken.add(side, quantity);
        }
    }

    /// Works the totals out from the steps.
    fn total(&mut self) {
        self.covered = self.steps.iter().map(|step| step.covered).sum();
        self.volume = Decimal::ZERO;
        self.variance = Decimal::ZERO;
        self.taken = Taken::default();
        for step in &self.steps {
            self.volume = self.volume.saturating_add(step.volume);
            self.variance = self.variance.saturating_add(step.variance);
            self.taken.add(Side::Buy, step.taken.bought);
            self.taken.add(Side::Sell, step.taken.sold);
        }
    }

    /// This window after a split of `ratio`, which multiplies every quantity in it, or `None` if
    /// one no longer fits a [`Decimal`]. A move is a fraction, which a split leaves as it is.
    pub(super) fn rescaled(&self, ratio: Decimal) -> Option<Self> {
        let mut window = self.clone();
        // What is under way ends at the split, so that every step is on one side of it.
        if let Some(trades) = window.trades.take() {
            window.count(Span {
                began: trades.from,
                ended: trades.last_at,
                open: trades.first,
                close: trades.last,
                volume: trades.volume,
                period: None,
            });
        }
        window.seal();
        for step in &mut window.steps {
            step.restate(|quantity| quantity.checked_mul(ratio))?;
        }
        window.restated = window.steps.len();
        if let Some(at_bar) = &mut window.at_bar {
            let volume = at_bar.counted.volume.checked_mul(ratio)?;
            at_bar.counted.volume = volume.round_dp(VOLUME_PLACES);
            at_bar.restated = at_bar.counted.volume;
        }
        window.last = window.last.map(|last| Last {
            close: None,
            ..last
        });
        window.total();
        Some(window)
    }

    /// Takes back a split of `ratio` that [`rescaled`](Self::rescaled) this window, from the steps
    /// it restated. What was counted since is on its own scale.
    fn undo_split(&mut self, ratio: Decimal) {
        for step in self.steps.iter_mut().take(self.restated) {
            let Some(()) = step.restate(|quantity| quantity.checked_div(ratio)) else {
                unreachable!("the split multiplied each quantity by {ratio}, so dividing it fits");
            };
        }
        self.restated = 0;
        if let Some(at_bar) = &mut self.at_bar {
            let restated = std::mem::take(&mut at_bar.restated);
            let Some(before) = restated.checked_div(ratio) else {
                unreachable!("the split multiplied the volume by {ratio}, so dividing it fits");
            };
            at_bar.counted.volume += before.round_dp(VOLUME_PLACES) - restated;
        }
        self.total();
    }
}

impl Step {
    /// Replaces each quantity by what `restated` makes of it, or stops at one it makes nothing of.
    fn restate(&mut self, restated: impl Fn(Decimal) -> Option<Decimal>) -> Option<()> {
        for quantity in [
            &mut self.volume,
            &mut self.taken.bought,
            &mut self.taken.sold,
        ] {
            *quantity = restated(*quantity)?.round_dp(VOLUME_PLACES);
        }
        Some(())
    }
}

/// A stretch of trading.
#[derive(Debug, Clone, Copy)]
struct Span {
    began: Timestamp,
    ended: Timestamp,
    open: Decimal,
    close: Decimal,
    volume: Decimal,
    period: Option<Duration>,
}

/// `to` over `from`, or `None` where either is not above zero, or it does not fit.
fn growth(from: Decimal, to: Decimal) -> Option<Decimal> {
    (from > Decimal::ZERO && to > Decimal::ZERO)
        .then(|| to.checked_div(from))
        .flatten()
}

/// The time from `from` to `to`, or zero if `to` is not after it.
fn between(from: Timestamp, to: Timestamp) -> Duration {
    Duration::try_from(to.duration_since(from)).unwrap_or_default()
}

/// The step of `step` that holds `at`, counted from the epoch so that it does not depend on when
/// the feed began: its first instant and the next one's. `None` at the end of representable time.
fn step_holding(at: Timestamp, step: Duration) -> Option<(Timestamp, Timestamp)> {
    let step = i128::try_from(step.as_nanos()).ok()?;
    let from = at.as_nanosecond().div_euclid(step) * step;
    // The first step of representable time may begin before it.
    let began = Timestamp::from_nanosecond(from).unwrap_or(Timestamp::MIN);
    let until = Timestamp::from_nanosecond(from.checked_add(step)?).ok()?;
    Some((began, until))
}

impl SimulatedVenue {
    /// Counts what `observation` of `instrument` says traded towards what its takers pay for their
    /// size, if this venue charges that: see [`MarketImpactConfig`]. Not where its session is
    /// `closed`, so that it matches nothing.
    pub(super) fn observe_volume(
        &mut self,
        instrument: &InstrumentNameExchange,
        observation: &MarketObservation,
        began: Option<Timestamp>,
        as_of: Timestamp,
        closed: bool,
    ) {
        let Some(impact) = self.impact.as_ref().filter(|_| !closed) else {
            return;
        };
        // Bars of one timeframe follow one another, so they overlap only in how they are labelled,
        // as a daily bar does that an early close cut short. One that follows the bars of a history
        // is the venue's first, so nothing else says where it began. Any other overlap is the same
        // trading again.
        let follows = observation
            .bar
            .and_then(|bar| impact.bar_before(instrument, bar.period?))
            .filter(|ended| *ended < as_of && began.is_some_and(|began| began < *ended));
        let began = match follows {
            Some(ended) => Some(
                self.first_session_open(instrument, as_of, Some(ended))
                    .map_or(ended, |open| ended.max(open)),
            ),
            None => began,
        };
        if let Some(impact) = &mut self.impact {
            impact.observe(instrument, observation, began, as_of);
        }
    }

    /// Keeps what `instrument`'s window counts now for the orders held for its next bar: see
    /// [`VolumeAsOf::LastBar`].
    pub(super) fn mark_bar_volume(&mut self, instrument: &InstrumentNameExchange) {
        if let Some(impact) = &mut self.impact {
            impact.mark_bar(instrument);
        }
    }

    /// This venue, counting `history`, what traded before its session starts at `start`, towards
    /// the window its [`MarketImpactConfig`] measures volume and volatility over, so that an order
    /// can take from the first instant.
    ///
    /// Each item is a bar that ended, or a trade that happened, at its instant, in an observation
    /// of an instrument this venue lists: of it, only [`bar`](MarketObservation::bar) and
    /// [`trade`](MarketObservation::trade) are read, as
    /// [`apply_market`](Self::apply_market) reads them for the window. Each instrument's items are
    /// ascending by time. Different instruments' may come in any order.
    ///
    /// - **It fills the window and nothing else.** It sets no price, matches no order and moves no
    ///   clock, so the venue still has no market for an instrument until it observes one.
    /// - **It ends before the session starts:** each bar ended by `start`, and each trade happened
    ///   before it, as one at the start is part of a bar that begins there. The venue would
    ///   otherwise price orders by what had not traded yet.
    /// - **Trading in both the history and the first observations counts once,** as trading in two
    ///   feeds of one instrument does. A trade no later than the history's last is taken to be in
    ///   the history.
    /// - **Too short a history is no error.** The window then holds what there is, and an order
    ///   that takes is rejected, with the reason, until the market observed has filled the rest.
    /// - **On a venue restored from a snapshot** it adds what came after the window's last trading,
    ///   such as the time the venue was down, and nothing from before that.
    ///
    /// # Caller obligations
    /// - Give the instant the session starts at.
    /// - Call it after [`with_session_calendar`](Self::with_session_calendar), if that is called:
    ///   what trades in a closed session is not counted, and a daily bar covers its session.
    /// - Give prices and volumes on the scale the instrument trades at when the session starts:
    ///   restated for every split by then, and for none this venue is still to be told of. Where a
    ///   restored venue is still to be told of a split the history spans, no scale is right for
    ///   both: give it none of that instrument's.
    ///
    /// # Errors
    /// See [`MarketHistoryError`].
    pub fn with_market_history<'a, History>(
        mut self,
        start: Timestamp,
        history: History,
    ) -> Result<Self, MarketHistoryError>
    where
        History: IntoIterator<Item = (&'a InstrumentNameExchange, Timestamp, MarketObservation)>,
    {
        /// What was read of one instrument's history.
        struct Read {
            latest: Timestamp,
            last_trade: Option<Timestamp>,
            /// What the window had counted before it.
            before: (Option<Last>, Option<Trades>),
        }

        if self.regime != VenueRegime::MarketDriven {
            return Err(MarketHistoryError::NoMarketFeed);
        }
        if self.impact.is_none() {
            return Err(MarketHistoryError::NoMarketImpact);
        }
        let mut read = FnvHashMap::<&InstrumentNameExchange, Read>::default();
        for (instrument, time, observation) in history {
            if !self.instruments.contains_key(instrument) {
                return Err(MarketHistoryError::UnknownInstrument(instrument.clone()));
            }
            let is_trade = observation.bar.is_none() && observation.trade.is_some();
            if (observation.bar.is_some() && time > start) || (is_trade && time >= start) {
                return Err(MarketHistoryError::IntoSession {
                    instrument: instrument.clone(),
                    time,
                    start,
                });
            }
            let read = read.entry(instrument).or_insert_with(|| Read {
                latest: time,
                last_trade: None,
                before: self.before_history(instrument),
            });
            if time < read.latest {
                return Err(MarketHistoryError::NotAscending {
                    instrument: instrument.clone(),
                    time,
                    previous: read.latest,
                });
            }
            read.latest = time;
            if is_trade {
                read.last_trade = Some(time);
            }
            self.count_history(instrument, time, observation);
        }

        let holds_for_next_bar = matches!(self.market_order_timing, MarketOrderTiming::NextBar(_));
        if let Some(impact) = &mut self.impact {
            for (instrument, read) in read {
                // Only now, as several trades may share the last instant.
                if let Some(time) = read.last_trade {
                    impact.trades_counted_to(instrument, time);
                }
                // An order a restored venue already holds for its next bar is priced on all before
                // that bar. A history that added nothing leaves what it was to be priced on.
                if holds_for_next_bar && impact.counted_to(instrument) != read.before {
                    impact.mark_bar(instrument);
                }
            }
        }
        Ok(self)
    }

    /// What `instrument`'s window had counted before any of its history, the trades of which it
    /// does not count again.
    fn before_history(
        &mut self,
        instrument: &InstrumentNameExchange,
    ) -> (Option<Last>, Option<Trades>) {
        let Some(impact) = &mut self.impact else {
            return (None, None);
        };
        let before = impact.counted_to(instrument);
        // The step under way would take a trade it holds already once more.
        if let (_, Some(trades)) = before {
            impact.trades_counted_to(instrument, trades.last_at);
        }
        before
    }

    /// Counts one bar or trade of `instrument`'s history, as of `time`.
    fn count_history(
        &mut self,
        instrument: &InstrumentNameExchange,
        time: Timestamp,
        observation: MarketObservation,
    ) {
        let observation = self.as_applied(instrument, observation);
        let bar = observation.bar;
        let closed = self.session_gates(instrument, time, bar.as_ref());
        let labelled = bar.and_then(|bar| session::labelled_start(&bar, time));
        let began = labelled.map(|labelled| {
            self.first_session_open(instrument, time, Some(labelled))
                .map_or(labelled, |open| labelled.max(open))
        });
        self.observe_volume(instrument, &observation, began, time, closed);
    }

    /// The most an order that takes on `side` of `instrument` may fill: what the book has left
    /// where the feed gives a size, else this account's share of recent volume where the venue sets
    /// one, measured `as_of`, else `None` for no limit.
    ///
    /// # Errors
    /// Why the venue cannot price the order's size, and so refuses it: see [`MarketImpactConfig`]'s
    /// `# The window`.
    pub(super) fn taker_room(
        &self,
        instrument: &InstrumentNameExchange,
        side: Side,
        as_of: VolumeAsOf,
    ) -> Result<Option<Decimal>, String> {
        if let Some(depth) = self.depth_available(instrument, side) {
            return Ok(Some(depth));
        }
        let Some(impact) = &self.impact else {
            return Ok(None);
        };
        let measured = impact.measure(instrument, as_of)?;
        let most = impact.config.max_share() * measured.volume;
        let left = (most - measured.taken.on(side)).max(Decimal::ZERO);
        Ok(Some(self.on_quantity_grid(instrument, left)))
    }

    /// What a taker on `side` for `quantity` of `instrument` fills at, where the venue prices it at
    /// `reference`: moved against it by the venue's slippage, which takes a draw, and then by what
    /// its size costs, measured `as_of`. Before any limit bounds it.
    pub(super) fn slipped(
        &mut self,
        instrument: &InstrumentNameExchange,
        side: Side,
        quantity: Decimal,
        reference: Decimal,
        as_of: VolumeAsOf,
    ) -> Decimal {
        let price = self.slippage.apply(side, reference);
        self.size_cost(instrument, side, as_of)
            .map_or(price, |cost| cost.charged(quantity, price))
    }

    /// What its size costs a taker on `side` of `instrument`, or `None` where it costs nothing: the
    /// venue charges none, or the feed gives the size on offer.
    ///
    /// Every taker's size is priced by this. An order has passed [`taker_room`](Self::taker_room),
    /// so only one of the venue's own trades can find its size unpriced: it pays nothing for it,
    /// with a warning.
    pub(super) fn size_cost(
        &mut self,
        instrument: &InstrumentNameExchange,
        side: Side,
        as_of: VolumeAsOf,
    ) -> Option<SizeCost> {
        if self.impact.is_none() || self.depth_available(instrument, side).is_some() {
            return None;
        }
        let impact = self.impact.as_mut()?;
        match impact.measure(instrument, as_of) {
            Ok(measured) => Some(SizeCost {
                config: impact.config,
                measured,
                side,
            }),
            Err(reason) => {
                if let Some(unmeasured) = impact.unmeasured.record() {
                    warn!(
                        instrument = %instrument,
                        unmeasured,
                        "SimulatedVenue priced a closing trade of its own with no market impact: \
                         {reason}. This warning is rate-limited; `unmeasured` is the running total \
                         for this venue"
                    );
                }
                None
            }
        }
    }

    /// Draws down what a taker on `side` of `instrument` can still take by the `quantity` one just
    /// took: of the book's size, and of this account's share of recent volume.
    pub(super) fn consume_liquidity(
        &mut self,
        instrument: &InstrumentNameExchange,
        side: Side,
        quantity: Decimal,
    ) {
        self.consume_depth(instrument, side, quantity);
        if let Some(impact) = &mut self.impact {
            impact.take(instrument, side, quantity);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    fn assert_near(left: f64, right: f64) {
        assert!((left - right).abs() <= right.abs() * 1e-8, "{left} {right}");
    }

    #[test]
    fn the_average_of_a_power_is_over_the_part_of_the_curve_covered() {
        assert_near(average_power(0.0, 0.04, 0.5), 0.2 * 2.0 / 3.0);
        // The whole is the mean of its parts, weighed by their width.
        let parts = average_power(0.0, 0.01, 0.5) * 0.25 + average_power(0.01, 0.04, 0.5) * 0.75;
        assert_near(parts, average_power(0.0, 0.04, 0.5));
        assert_near(average_power(1.0, 3.0, 1.0), 2.0);
        assert_near(average_power(0.0, 3.0, 2.0), 3.0);
        assert_eq!(average_power(0.0, 0.0, 0.5), 0.0);
    }

    /// Either side of where the middle of the curve stands in for its average.
    #[test]
    fn a_narrow_part_of_the_curve_is_averaged_without_losing_its_digits() {
        for exponent in [0.5, 0.6, 2.0] {
            for width in [1e-15, 0.99e-5, 1.01e-5] {
                let middle: f64 = 0.1 + width / 2.0;
                let average = average_power(0.1, 0.1 + width, exponent);
                assert_near(average, middle.powf(exponent));
            }
        }
    }

    #[test]
    fn a_cost_is_against_the_order_whatever_the_sign_of_the_price() {
        let quarter = d("0.25");
        assert_eq!(moved_against(Side::Buy, d("100"), quarter), d("125"));
        assert_eq!(moved_against(Side::Sell, d("100"), quarter), d("80"));
        assert_eq!(moved_against(Side::Buy, d("-100"), quarter), d("-80"));
        assert_eq!(moved_against(Side::Sell, d("-100"), quarter), d("-125"));
        assert_eq!(moved_against(Side::Sell, d("3"), Decimal::ZERO), d("3"));
        assert!(moved_against(Side::Sell, d("100"), d("1000")) > Decimal::ZERO);
    }

    #[test]
    fn a_price_at_or_below_zero_has_no_growth() {
        assert_eq!(growth(d("2"), d("3")), Some(d("1.5")));
        for (from, to) in [("0", "1"), ("1", "0"), ("-1", "1"), ("1", "-1")] {
            assert_eq!(growth(d(from), d(to)), None);
        }
    }

    #[test]
    fn a_step_is_counted_from_the_epoch_and_holds_its_first_instant() {
        let at = |seconds| Timestamp::from_second(seconds).unwrap();
        let minute = Duration::from_secs(60);
        assert_eq!(step_holding(at(60), minute), Some((at(60), at(120))));
        assert_eq!(step_holding(at(119), minute), Some((at(60), at(120))));
        assert_eq!(step_holding(at(-1), minute), Some((at(-60), at(0))));
        assert_eq!(step_holding(Timestamp::MAX, minute), None);
    }
}
