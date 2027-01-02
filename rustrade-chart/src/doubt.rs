//! What a recording's marks say may be wrong or missing in a view.

use crate::{View, slots::Slots, slots::millis};
use jiff::Timestamp;
use rustrade::{
    engine::state::connectivity::ConnectivityDimension,
    recording::{RecordedMarkKind, Recording},
};
use rustrade_execution::fill_recovery::FillRecoveryScope;
use rustrade_instrument::{exchange::ExchangeIndex, instrument::InstrumentIndex};
use serde::Serialize;
use std::collections::BTreeSet;

/// What may have left part of a view wrong. Declared in the order a legend has them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Cause {
    /// Market data was down, so prices are missing.
    Prices,
    /// An account stream was down or its fills were given up, so fills may be missing.
    Fills,
    /// The engine's position was not the venue's.
    Position,
    /// The recording says something this version cannot read.
    Unread,
}

/// How a [`Cause`] is drawn, so that it can be told from the others without its colour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Form {
    /// It lasts: a band over every panel, with a solid edge at the top of each.
    Top,
    /// It lasts: a band over every panel, with a solid edge at the bottom of each.
    Bottom,
    /// It is of one instant: a diamond at the top of the first panel.
    Diamond,
}

impl Cause {
    pub(crate) const ALL: [Self; 4] = [Self::Prices, Self::Fills, Self::Position, Self::Unread];

    /// What a legend says of it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Prices => "Market data down",
            Self::Fills => "Account stream down, or fills may be missing",
            Self::Position => "Position differed from the venue's",
            Self::Unread => "A mark this version cannot read",
        }
    }

    pub(crate) fn form(self) -> Form {
        match self {
            Self::Prices => Form::Top,
            Self::Fills => Form::Bottom,
            Self::Position | Self::Unread => Form::Diamond,
        }
    }
}

/// One thing that may have left part of a view wrong, and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Doubt {
    pub(crate) cause: Cause,
    pub(crate) from: Timestamp,
    /// No earlier than `from`.
    pub(crate) to: Timestamp,
    /// For a reader, with the times as they were recorded.
    pub(crate) text: String,
}

/// A [`Doubt`] and the slots it is over, the first and the last.
#[derive(Debug)]
pub(crate) struct Placed {
    pub(crate) first: usize,
    pub(crate) last: usize,
    pub(crate) doubt: Doubt,
}

/// What `recording` says may be wrong in `view`, by when it began.
pub(crate) fn of(recording: &Recording, view: View) -> Vec<Doubt> {
    let shown = Shown::new(recording, view);
    let mut doubts = Vec::new();
    let mut down: Vec<(ConnectivityDimension, ExchangeIndex, Timestamp)> = Vec::new();
    for mark in &recording.marks {
        let time = mark.time;
        match &mark.kind {
            RecordedMarkKind::StreamDown { exchange, stream } => {
                let known = down.iter().any(|(s, e, _)| (s, e) == (stream, exchange));
                if shown.hears(*stream, *exchange) && !known {
                    down.push((*stream, *exchange, time));
                }
            }
            RecordedMarkKind::StreamUp { exchange, stream } => {
                if !shown.hears(*stream, *exchange) {
                    continue;
                }
                let (cause, what) = shown.stream(*stream, *exchange);
                let since = down
                    .iter()
                    .position(|(s, e, _)| (s, e) == (stream, exchange));
                let (from, text) = match since.map(|at| down.swap_remove(at)) {
                    Some((_, _, from)) => (from, format!("{from} to {time}  {what} down")),
                    None => (
                        time,
                        format!("{time}  {what} up again, and not recorded since when it was down"),
                    ),
                };
                doubts.push(Doubt::new(cause, from, time, text));
            }
            RecordedMarkKind::FillRecoveryGaveUp { exchange, gap } => {
                let concerned = match &gap.scope {
                    FillRecoveryScope::Instruments(those) => {
                        those.iter().any(|instrument| shown.has(*instrument))
                    }
                    _ => shown.hears(ConnectivityDimension::Account, *exchange),
                };
                if concerned {
                    let (start, end) = (gap.start, gap.end);
                    let text = format!(
                        "{start} to {end}  fills of {} may be missing: {}",
                        shown.exchange(*exchange),
                        gap.reason
                    );
                    // It can reach back to before the recording began, where nothing is drawn.
                    let from = start.max(recording.time_start);
                    doubts.push(Doubt::new(Cause::Fills, from, end, text));
                }
            }
            RecordedMarkKind::PositionDrift(drift) => {
                if shown.has(drift.instrument) {
                    let text = format!(
                        "{time}  position in {} was {} here and {} at the venue",
                        shown.instrument(drift.instrument),
                        drift.quantity_engine.normalize(),
                        drift.quantity_venue.normalize(),
                    );
                    doubts.push(Doubt::new(Cause::Position, time, time, text));
                }
            }
            // Of any instrument, as far as can be told.
            _ => {
                let text = format!("{time}  the recording has a mark this version cannot read");
                doubts.push(Doubt::new(Cause::Unread, time, time, text));
            }
        }
    }
    for (stream, exchange, from) in down {
        let (cause, what) = shown.stream(stream, exchange);
        let text = format!("{from}  {what} down, and not up again when the recording ended");
        doubts.push(Doubt::new(cause, from, recording.time_end, text));
    }
    doubts.sort_by_key(|doubt| doubt.from);
    doubts
}

impl Doubt {
    fn new(cause: Cause, from: Timestamp, to: Timestamp, text: String) -> Self {
        Self {
            cause,
            from,
            // A recording read back is not checked to be in time order.
            to: to.max(from),
            text,
        }
    }
}

/// The instruments whose figures a view shows.
struct Shown<'a> {
    recording: &'a Recording,
    view: View,
    /// The exchanges that price any of them, and those that any of them is traded on. Worked out
    /// once, since a run can have many instruments and many marks.
    priced_by: BTreeSet<ExchangeIndex>,
    traded_on: BTreeSet<ExchangeIndex>,
}

impl<'a> Shown<'a> {
    fn new(recording: &'a Recording, view: View) -> Self {
        let mut shown = Self {
            recording,
            view,
            priced_by: BTreeSet::new(),
            traded_on: BTreeSet::new(),
        };
        for (index, instrument) in recording.instruments.iter().enumerate() {
            if shown.has(InstrumentIndex::new(index)) {
                shown.priced_by.insert(*instrument.data_exchange());
                shown.traded_on.insert(instrument.exchange);
            }
        }
        shown
    }

    fn has(&self, instrument: InstrumentIndex) -> bool {
        match self.view {
            View::Instrument(shown) => shown == instrument,
            View::Total(asset) => {
                let recorded = self.recording.instruments.get(instrument.index());
                recorded.is_some_and(|recorded| recorded.underlying.quote == asset)
            }
        }
    }

    /// Whether any of them is priced, or traded, by what this stream of `exchange` sends.
    fn hears(&self, stream: ConnectivityDimension, exchange: ExchangeIndex) -> bool {
        let heard = match stream {
            ConnectivityDimension::MarketData => &self.priced_by,
            ConnectivityDimension::Account => &self.traded_on,
        };
        heard.contains(&exchange)
    }

    fn stream(&self, stream: ConnectivityDimension, exchange: ExchangeIndex) -> (Cause, String) {
        let exchange = self.exchange(exchange);
        match stream {
            ConnectivityDimension::MarketData => {
                (Cause::Prices, format!("market data of {exchange}"))
            }
            ConnectivityDimension::Account => {
                (Cause::Fills, format!("account stream of {exchange}"))
            }
        }
    }

    fn exchange(&self, exchange: ExchangeIndex) -> String {
        let recorded = self.recording.exchanges.get(exchange.index());
        recorded.map_or_else(|| exchange.to_string(), ToString::to_string)
    }

    fn instrument(&self, instrument: InstrumentIndex) -> String {
        let recorded = self.recording.instruments.get(instrument.index());
        recorded.map_or_else(
            || instrument.to_string(),
            |recorded| recorded.name_exchange.to_string(),
        )
    }
}

/// The instants `doubts` begin and end at.
pub(crate) fn instants(doubts: &[Doubt]) -> impl Iterator<Item = i64> {
    let ends = doubts.iter().flat_map(|doubt| [doubt.from, doubt.to]);
    ends.map(millis)
}

/// `doubts` where they are among `slots`, without those outside them.
pub(crate) fn place(doubts: Vec<Doubt>, slots: &Slots) -> Vec<Placed> {
    let place = |doubt: Doubt| {
        Some(Placed {
            first: slots.find(millis(doubt.from))?,
            last: slots.find(millis(doubt.to))?,
            doubt,
        })
    };
    doubts.into_iter().filter_map(place).collect()
}

/// The slots `cause` is over, as their first and last, each slot in one of them only.
pub(crate) fn bands(doubts: &[Placed], cause: Cause) -> Vec<(usize, usize)> {
    let of_cause = doubts.iter().filter(|placed| placed.doubt.cause == cause);
    // By when they began, so by their first slot too.
    joined(of_cause.map(|placed| (placed.first, placed.last)), cause)
}

/// `stretches` of `cause`, each as its first and last place, with no place in two of them. Bands
/// side by side are one, and diamonds side by side are not. They must be in the order of their
/// first place.
pub(crate) fn joined(
    stretches: impl Iterator<Item = (usize, usize)>,
    cause: Cause,
) -> Vec<(usize, usize)> {
    let reach = usize::from(cause.form() != Form::Diamond);
    let mut joined: Vec<(usize, usize)> = Vec::new();
    for (first, last) in stretches {
        match joined.last_mut() {
            Some((_, end)) if first <= *end + reach => *end = last.max(*end),
            _ => joined.push((first, last)),
        }
    }
    joined
}
