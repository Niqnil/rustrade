#[cfg(feature = "png")]
use crate::png;
use crate::{image, page, view};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade::recording::Recording;
use rustrade_data::subscription::candle::Candle;
use rustrade_instrument::{asset::AssetIndex, instrument::InstrumentIndex};
use std::{collections::BTreeMap, ops::RangeInclusive};
use thiserror::Error;

/// The most bars one view holds unless [`Chart::with_max_bars`] says otherwise, which also says
/// what counts as one.
///
/// About half a year of one-minute candles in a market that never closes. The browser holds all of
/// the view on screen in memory: about 0.7 GB at this limit with three indicators, in Chrome.
pub const DEFAULT_MAX_BARS: usize = 250_000;

/// How long each side of an image may be, in pixels.
pub(crate) const IMAGE_SIDES: RangeInclusive<u32> = 300..=16_384;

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

    /// The title of the page and of an image, "Recorded run" unless set.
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
    /// from before it. They need not be the ones the strategy saw. Longer ones make a smaller
    /// chart, with more of the run's fills on each.
    ///
    /// Giving none is an error, [`ChartError::NoCandles`]. To draw an instrument from its fills and
    /// samples alone, leave this call out.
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
    ///
    /// When the instrument has candles, every point must be within its chart, or
    /// [`to_html`](Self::to_html) returns [`ChartError::IndicatorOutsideChart`]. An indicator
    /// worked out from a longer history than the candles given has to be cut to theirs.
    #[must_use]
    pub fn with_indicator(mut self, instrument: InstrumentIndex, indicator: Indicator) -> Self {
        self.indicators
            .entry(instrument)
            .or_default()
            .push(indicator);
        self
    }

    /// The most bars one view of the HTML file may hold. [`DEFAULT_MAX_BARS`] unless set. An image
    /// has no limit.
    ///
    /// A bar is a candle, or an instant outside the candles at which the run filled an order, its
    /// position was sampled, or an [outage](crate#where-a-run-may-be-wrong-or-incomplete) began or
    /// ended. In a view without candles, every such instant is one, and so is every point of an
    /// indicator. The total PnL's view never has candles: it has a bar for each instant the PnL was
    /// sampled at, or an outage began or ended.
    ///
    /// Above the limit, [`to_html`](Self::to_html) returns [`ChartError::TooManyBars`]. Either
    /// raise it, for a machine with memory to spare, or draw fewer bars:
    /// - **For the total's view,** or one without candles, record the run with
    ///   [`RecordingOptions::with_interval`](rustrade::recording::RecordingOptions::with_interval),
    ///   which samples less often. Fills and an indicator's points stay.
    /// - **For a view with candles,** give longer ones, over the whole run.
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
        page::html(&self.title, view::entries(self)?)
    }

    /// The content of an SVG file that shows `view`, drawn as `options` say. See
    /// [Images](crate#images).
    ///
    /// Its text is in whatever sans-serif font the program that shows it has.
    ///
    /// # Errors
    ///
    /// See [`ChartError`]. A view the run has nothing in is [`ChartError::NothingToDraw`].
    /// [`with_max_bars`](Self::with_max_bars) does not limit an image.
    pub fn to_svg(&self, view: View, options: &ImageOptions) -> Result<String, ChartError> {
        image::svg(self, view, options, |_| true)
    }

    /// The content of a PNG file that shows `view`, drawn as `options` say: the image
    /// [`to_svg`](Self::to_svg) gives, [`with_scale`](ImageOptions::with_scale) times its size.
    ///
    /// Needs the crate's `png` feature.
    ///
    /// Its text is in a sans-serif font installed on the machine that runs this, or in another if
    /// there is none, but not in one whose name says it is for symbols. The first call looks for the
    /// fonts, which can take a while where there are many, and later calls use what it found. A
    /// letter this font does not have is drawn in another that has it, or if none does, as a box or
    /// not at all, without an error.
    ///
    /// It draws before it returns, so in async code call it from a blocking task. It holds up to
    /// about eight bytes for each pixel: 2 GiB for the largest image.
    ///
    /// # Errors
    ///
    /// As [`to_svg`](Self::to_svg), [`ChartError::PngScale`] for a scale that cannot be drawn, and
    /// [`ChartError::NoFont`] on a machine with no font for text, as many containers are.
    #[cfg(feature = "png")]
    pub fn to_png(&self, view: View, options: &ImageOptions) -> Result<Vec<u8>, ChartError> {
        let svg = image::svg(self, view, options, png::knows)?;
        let ((width, height), scale) = (options.size, options.scale);
        let sides = [width, height].map(|side| side.saturating_mul(scale));
        if sides.iter().any(|side| !IMAGE_SIDES.contains(side)) {
            return Err(ChartError::PngScale {
                width,
                height,
                scale,
            });
        }
        png::png(&svg, sides.into(), png::system_fonts())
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
    /// joins the points on either side. Values are drawn to nine significant digits. For an
    /// instrument without candles, each point has a place of its own.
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

    /// Draw the line in `colour`, any CSS colour, such as `#e91e63`. One is chosen unless set, or
    /// when the browser does not know the one given.
    ///
    /// For an image, use a `#` code, one of the older colour names, or `rgb()` with commas. What
    /// shows an SVG may leave out a line in a colour it does not know, which `Chart::to_svg` cannot
    /// tell. `Chart::to_png` chooses a colour for one it does not know, such as `rebeccapurple`.
    #[must_use]
    pub fn with_colour(self, colour: impl Into<String>) -> Self {
        Self {
            colour: Some(colour.into()),
            ..self
        }
    }
}

/// Where an [`Indicator`] is drawn.
///
/// `#[non_exhaustive]`, so a place can be added without breaking a caller that matches on it.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Panel {
    /// Over the candles, on the price's scale.
    Price,
    /// In a panel of its own, with every other indicator of the instrument that names the same one.
    Named(String),
}

/// One of the views a [`Chart`] has: what the selector of the HTML file lists, and what one image
/// shows. See [What the file shows](crate#what-the-file-shows).
///
/// `#[non_exhaustive]`, so a view can be added without breaking a caller that matches on it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    /// The PnL of every instrument quoted in this asset, and its drawdown.
    Total(AssetIndex),
    /// One instrument: its price, fills, position and PnL, beside the total of its quote asset.
    Instrument(InstrumentIndex),
}

/// How to draw an image of a [`View`]: 1200 by 700, in light colours, over the whole run unless
/// set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageOptions {
    pub(crate) size: (u32, u32),
    #[cfg(feature = "png")]
    pub(crate) scale: u32,
    pub(crate) theme: Theme,
    pub(crate) range: Option<(Timestamp, Timestamp)>,
}

impl Default for ImageOptions {
    fn default() -> Self {
        Self {
            size: (1200, 700),
            #[cfg(feature = "png")]
            scale: 2,
            theme: Theme::Light,
            range: None,
        }
    }
}

impl ImageOptions {
    /// The width and height, each from 300 to 16,384. A wider image has room for more bars before
    /// it merges any, and one with many panels has to be taller.
    #[must_use]
    pub fn with_size(self, width: u32, height: u32) -> Self {
        Self {
            size: (width, height),
            ..self
        }
    }

    /// How many pixels of a PNG each unit of the [size](Self::with_size) has across and down: 2
    /// unless set, which is sharp on most screens. No side may come to more than 16,384 pixels. An
    /// SVG is sharp at any size, so this does not change one.
    #[cfg(feature = "png")]
    #[must_use]
    pub fn with_scale(self, scale: u32) -> Self {
        Self { scale, ..self }
    }

    /// The colours.
    #[must_use]
    pub fn with_theme(self, theme: Theme) -> Self {
        Self { theme, ..self }
    }

    /// Show only the bars that close from `from` to `to`, both included.
    ///
    /// The position, PnL and drawdown are the same as over the whole run: the PnL does not start
    /// from zero at `from`. The figures at the top stay those of the whole run, and say so.
    #[must_use]
    pub fn with_range(self, from: Timestamp, to: Timestamp) -> Self {
        Self {
            range: Some((from, to)),
            ..self
        }
    }
}

/// The colours of an image. The HTML file follows the browser's setting instead.
///
/// `#[non_exhaustive]`, so a theme can be added without breaking a caller that matches on it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Theme {
    /// Dark on white.
    #[default]
    Light,
    /// Light on near-black.
    Dark,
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
    /// An instrument was given an empty set of candles, as when a query for them found none.
    #[error("the candles given for {name} are an empty set")]
    NoCandles {
        /// The instrument.
        instrument: InstrumentIndex,
        /// The instrument, as its exchange names it.
        name: String,
    },
    /// The candles given for an instrument are not in the order of their close, or two close within
    /// one millisecond.
    #[error(
        "the candle of {name} closing at {time} is not a millisecond or more after the one before it"
    )]
    CandlesOutOfOrder {
        /// The instrument.
        instrument: InstrumentIndex,
        /// The instrument, as its exchange names it.
        name: String,
        /// The close of the first candle out of order.
        time: Timestamp,
    },
    /// A view would hold more than [`Chart::with_max_bars`] allows. That method says what counts as
    /// a bar, and how to have fewer.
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
    #[error("the indicator {indicator} has a point at {time}, outside the chart of {name}")]
    IndicatorOutsideChart {
        /// The indicator's name.
        indicator: String,
        /// The instrument.
        instrument: InstrumentIndex,
        /// The instrument, as its exchange names it.
        name: String,
        /// The point's time.
        time: Timestamp,
    },
    /// An indicator has a value that is not a finite number.
    #[error("the indicator {indicator} of {name} has no finite value at {time}")]
    IndicatorNotFinite {
        /// The indicator's name.
        indicator: String,
        /// The instrument.
        instrument: InstrumentIndex,
        /// The instrument, as its exchange names it.
        name: String,
        /// The point's time.
        time: Timestamp,
    },
    /// A value is too large for a browser to hold exactly: more than 15 digits before the point.
    #[error("a value in the {series} of {view} is too large to draw: {value}")]
    ValueTooLarge {
        /// The view, as the selector would name it.
        view: String,
        /// What the value is of, such as "candles" or "position".
        series: &'static str,
        /// The value, or the largest in its series.
        value: Decimal,
    },
    /// The run has nothing in the view an image was asked of, and no candles or indicators were
    /// given for it.
    #[error(
        "there is nothing to draw in {view}: the run did nothing there, and no candles were given"
    )]
    NothingToDraw {
        /// The view, as the selector would name it.
        view: String,
    },
    /// No bar of the view closes in the range an image was asked to show.
    #[error("no bar of {view} closes from {from} to {to}")]
    EmptyRange {
        /// The view, as the selector would name it.
        view: String,
        /// The start of the range.
        from: Timestamp,
        /// Its end.
        to: Timestamp,
    },
    /// A side of the size asked for is too short or too long to draw.
    #[error("an image of {width} by {height} cannot be drawn: a side is from 300 to 16384")]
    ImageSize {
        /// The width asked for.
        width: u32,
        /// The height asked for.
        height: u32,
    },
    /// A PNG at this scale would have no pixels, or a side of more than 16,384.
    #[cfg(feature = "png")]
    #[error(
        "an image of {width} by {height} cannot be drawn at a scale of {scale}: no side may come \
         to more than 16384 pixels, nor to none"
    )]
    PngScale {
        /// The width asked for, before it is scaled.
        width: u32,
        /// The height asked for, before it is scaled.
        height: u32,
        /// The scale asked for.
        scale: u32,
    },
    /// The panels of a view do not fit in the height given.
    #[error("the panels of {view} need an image at least {least} high, not {height}")]
    ImageTooShort {
        /// The view, as the selector would name it.
        view: String,
        /// The height given.
        height: u32,
        /// The least it takes at this width.
        least: u32,
    },
    /// The machine has no font to draw a PNG's text in. Install one, such as DejaVu Sans, and start
    /// the program again, or draw an SVG.
    #[cfg(feature = "png")]
    #[error("no font installed on this machine can draw the image's text")]
    NoFont,
    /// The PNG could not be drawn or written.
    #[cfg(feature = "png")]
    #[error("the PNG could not be drawn: {0}")]
    Png(String),
    /// The data could not be written as JSON.
    #[error("the chart's data could not be written: {0}")]
    Json(String),
}
