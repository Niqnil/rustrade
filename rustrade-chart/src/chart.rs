use crate::{page, view};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade::recording::Recording;
use rustrade_data::subscription::candle::Candle;
use rustrade_instrument::instrument::InstrumentIndex;
use std::collections::BTreeMap;
use thiserror::Error;

/// The most candles one view holds unless [`Chart::with_max_bars`] says otherwise.
///
/// About half a year of one-minute candles in a market that never closes. The browser holds all of
/// the view on screen in memory: about 0.7 GB at this limit with three indicators, in Chrome.
pub const DEFAULT_MAX_BARS: usize = 250_000;

/// A recorded run to draw. See the [crate docs](crate) for what the file shows.
#[derive(Debug, Clone)]
pub struct Chart<'a> {
    pub(crate) recording: &'a Recording,
    pub(crate) title: String,
    pub(crate) max_bars: usize,
    pub(crate) candles: BTreeMap<InstrumentIndex, Vec<Candle>>,
    pub(crate) indicators: BTreeMap<InstrumentIndex, Vec<Indicator>>,
}

impl<'a> Chart<'a> {
    /// A chart of `recording`, with no candles or indicators yet.
    pub fn new(recording: &'a Recording) -> Self {
        Self {
            recording,
            title: "Recorded run".to_owned(),
            max_bars: DEFAULT_MAX_BARS,
            candles: BTreeMap::new(),
            indicators: BTreeMap::new(),
        }
    }

    /// The title of the page, "Recorded run" unless set.
    #[must_use]
    pub fn with_title(self, title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            ..self
        }
    }

    /// Draw `candles` as the price of `instrument`, in place of any given before.
    ///
    /// They must be in the order they closed, no two within the same millisecond, and on the price
    /// scale the run traded at: candles adjusted for a later split do not line up with the fills
    /// from before it. Give the same candles the strategy saw, or finer ones of the same period.
    #[must_use]
    pub fn with_candles(
        mut self,
        instrument: InstrumentIndex,
        candles: impl IntoIterator<Item = Candle>,
    ) -> Self {
        self.candles
            .insert(instrument, candles.into_iter().collect());
        self
    }

    /// Draw `indicator` on the chart of `instrument`, beside any given before.
    #[must_use]
    pub fn with_indicator(mut self, instrument: InstrumentIndex, indicator: Indicator) -> Self {
        self.indicators
            .entry(instrument)
            .or_default()
            .push(indicator);
        self
    }

    /// The most candles, with fills and samples outside them, that one view may hold.
    /// [`DEFAULT_MAX_BARS`] unless set.
    ///
    /// Above it, [`to_html`](Self::to_html) returns [`ChartError::TooManyBars`]. Raise it for a
    /// machine with memory to spare, or draw fewer: a part of the run, or longer candles.
    #[must_use]
    pub fn with_max_bars(self, max_bars: usize) -> Self {
        Self { max_bars, ..self }
    }

    /// The content of the HTML file.
    ///
    /// # Errors
    ///
    /// See [`ChartError`]. A chart that would leave out something it was given is an error.
    pub fn to_html(&self) -> Result<String, ChartError> {
        page::html(&self.title, &view::views(self)?)
    }
}

/// A named series of the caller's own, such as an average or a signal. The library computes none,
/// so what is drawn is what the strategy used.
#[derive(Debug, Clone, PartialEq)]
pub struct Indicator {
    pub(crate) name: String,
    pub(crate) panel: Panel,
    pub(crate) points: Vec<(Timestamp, f64)>,
    pub(crate) colour: Option<String>,
}

impl Indicator {
    /// A line named `name` through `points`.
    ///
    /// A point is drawn at the candle it falls in, as a fill is, and of several in one candle the
    /// latest. Leave a point out where the indicator has no value, as while it warms up: the line
    /// joins the points on either side. Values are drawn to nine significant digits.
    pub fn new(
        name: impl Into<String>,
        panel: Panel,
        points: impl IntoIterator<Item = (Timestamp, f64)>,
    ) -> Self {
        Self {
            name: name.into(),
            panel,
            points: points.into_iter().collect(),
            colour: None,
        }
    }

    /// Draw the line in `colour`, a CSS colour such as `#e91e63`. One is chosen unless set.
    #[must_use]
    pub fn with_colour(self, colour: impl Into<String>) -> Self {
        Self {
            colour: Some(colour.into()),
            ..self
        }
    }
}

/// Where an [`Indicator`] is drawn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Panel {
    /// Over the candles, on the price's scale.
    Price,
    /// In a panel of its own, with every other indicator of the instrument that names the same one.
    Named(String),
}

/// Why a [`Chart`] could not be drawn.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum ChartError {
    /// Candles or an indicator were given for an instrument the recording does not have, or the
    /// recording names an instrument or asset it does not have.
    #[error("the recording has no {what} at index {index}")]
    NotRecorded {
        /// "instrument" or "asset".
        what: &'static str,
        /// The index that names nothing.
        index: usize,
    },
    /// The recording has nothing to draw, and no candles were given.
    #[error("there is nothing to draw: no candles were given and the recording holds no activity")]
    Empty,
    /// The candles given for an instrument are not in the order of their close, or two close within
    /// one millisecond.
    #[error(
        "the candles of {instrument} are not in the order they closed, each at its own millisecond"
    )]
    CandlesOutOfOrder {
        /// The instrument, as its exchange names it.
        instrument: String,
    },
    /// A view would hold more than [`Chart::with_max_bars`] allows.
    #[error("the chart of {view} would hold {bars} bars, more than the limit of {limit}")]
    TooManyBars {
        /// The view, as the selector would name it.
        view: String,
        /// How many it would hold.
        bars: usize,
        /// The limit.
        limit: usize,
    },
    /// An indicator has a point outside the time its instrument's chart covers.
    #[error("the indicator {indicator} has a point at {time}, outside the chart of {instrument}")]
    IndicatorOutsideChart {
        /// The indicator's name.
        indicator: String,
        /// The instrument, as its exchange names it.
        instrument: String,
        /// The point's time.
        time: Timestamp,
    },
    /// An indicator has a value that is not a finite number.
    #[error("the indicator {indicator} has no finite value at {time}")]
    IndicatorNotFinite {
        /// The indicator's name.
        indicator: String,
        /// The point's time.
        time: Timestamp,
    },
    /// A value is too large for a browser to hold exactly: more than 15 digits before the point.
    #[error("{value} is too large to draw")]
    ValueTooLarge {
        /// The value, or the largest in its series.
        value: Decimal,
    },
    /// The data could not be written as JSON.
    #[error("the chart's data could not be written: {0}")]
    Json(#[from] serde_json::Error),
}
