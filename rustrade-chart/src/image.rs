//! Draws one view as an SVG image.
//!
//! Every length is in the image's own units, one pixel each at a scale of 1.

use crate::{
    Chart, ChartError, ImageOptions, Panel, Theme, View,
    chart::IMAGE_SIDES,
    doubt::{self, Cause, Form},
    series::{Action, Activity, Fill, Series},
    slots::millis,
};
use jiff::Timestamp;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use rustrade_instrument::Side;
use std::{collections::BTreeMap, fmt::Write as _, ops::Range};

const UP: &str = "#26a69a";
const DOWN: &str = "#ef5350";
const FLIP: &str = "#ab47bc";
const FALL: &str = "#e57373";
const HELD: &str = "#5c85d6";
const LINES: [&str; 5] = ["#2962ff", "#ff9800", "#9c27b0", "#009688", "#795548"];

const MARGIN: u32 = 12;
const TITLE: u32 = 17;
const TEXT: u32 = 12;
/// From one line of text to the next.
const LEADING: u32 = 17;
/// The least height of a panel's plot.
const LEAST_PLOT: u32 = 40;
/// Between two panels, and around their plots.
const GAP: u32 = 6;
/// Room for the times below the last panel.
const TIMES: u32 = 20;
/// What a legend leaves free at the right, for an axis whose width is not known yet.
const AXIS_GUESS: u32 = 90;
/// The least width of a bar. With more bars than fit at this, neighbours are merged.
const LEAST_STEP: u32 = 3;
/// The most decimal places a scale names a value with. One that needs more has a power of ten.
const MOST_PLACES: usize = 15;
/// The width of a line.
const THIN: f64 = 1.3;
/// Without this, a faint line shows between boxes side by side.
const CRISP: &str = " shape-rendering=\"crispEdges\"";
/// How far apart two markers of one bar are.
const MARK: f64 = 9.0;
/// How high the solid edge of a band is.
const EDGE: f64 = 3.0;
/// How strong the tint of a band is.
const TINT: &str = " fill-opacity=\"0.16\"";

/// The colours of a theme.
struct Palette {
    back: &'static str,
    text: &'static str,
    soft: &'static str,
    line: &'static str,
    /// Where prices may be missing, and where fills may be.
    prices: &'static str,
    fills: &'static str,
}

impl Palette {
    fn of(theme: Theme) -> Self {
        match theme {
            Theme::Light => Self {
                back: "#ffffff",
                text: "#1c2026",
                soft: "#69707d",
                line: "#e3e6ea",
                prices: "#eda100",
                fills: "#4a3aa7",
            },
            Theme::Dark => Self {
                back: "#14171c",
                text: "#dfe3e8",
                soft: "#949ba7",
                line: "#2a2f37",
                prices: "#c98500",
                fills: "#9085e9",
            },
        }
    }

    fn of_cause(&self, cause: Cause) -> &'static str {
        match cause {
            Cause::Prices => self.prices,
            Cause::Fills => self.fills,
            Cause::Position => self.text,
            Cause::Unread => self.soft,
        }
    }
}

/// The SVG image of `view`.
///
/// `knows` says whether what will draw the image knows a colour. A line in one it does not is drawn
/// in one of ours.
pub(crate) fn svg(
    chart: &Chart<'_>,
    view: View,
    options: &ImageOptions,
    knows: impl Fn(&str) -> bool,
) -> Result<String, ChartError> {
    let (width, height) = options.size;
    if !IMAGE_SIDES.contains(&width) || !IMAGE_SIDES.contains(&height) {
        return Err(ChartError::ImageSize { width, height });
    }
    let activity = Activity::of(chart.recording);
    let series = Series::of(chart, &activity, view, None)?;
    if series.slots.times.is_empty() {
        return Err(ChartError::NothingToDraw { view: series.name });
    }
    let shown = shown(&series, options)?;
    let mut panels = panels(&series, &shown, knows);
    let doubts = doubts(&series, &shown);
    if let Some(first) = panels.first_mut() {
        let palette = Palette::of(options.theme);
        for (cause, _) in &doubts {
            let sign = match cause.form() {
                Form::Top => Sign::Top,
                Form::Bottom => Sign::Bottom,
                Form::Diamond => Sign::Diamond,
            };
            first.key(sign, palette.of_cause(*cause), cause.name());
        }
    }
    Ok(Drawing::new(chart, &series, options, shown, &panels)?.draw(&panels, &doubts))
}

/// The slots of `series` in the range asked for.
fn shown(series: &Series<'_>, options: &ImageOptions) -> Result<Range<usize>, ChartError> {
    let times = &series.slots.times;
    let Some((from, to)) = options.range else {
        return Ok(0..times.len());
    };
    let first = times.partition_point(|time| *time < millis(from));
    let end = times.partition_point(|time| *time <= millis(to));
    if first >= end {
        return Err(ChartError::EmptyRange {
            view: series.name.clone(),
            from,
            to,
        });
    }
    Ok(first..end)
}

/// Where a view is in doubt, for each cause there is: the first and the last place of each stretch.
type Doubts = Vec<(Cause, Vec<(usize, usize)>)>;

/// What is in doubt among the slots `shown`.
fn doubts(series: &Series<'_>, shown: &Range<usize>) -> Doubts {
    let of_cause = |cause| {
        let bands = doubt::bands(&series.doubts, cause).into_iter();
        let bands = bands.filter(|(first, last)| *first < shown.end && *last >= shown.start);
        let places = bands.map(|(first, last)| {
            let first = first.max(shown.start) - shown.start;
            (first, last.min(shown.end - 1) - shown.start)
        });
        (cause, places.collect::<Vec<_>>())
    };
    let doubts = Cause::ALL.into_iter().map(of_cause);
    doubts.filter(|(_, places)| !places.is_empty()).collect()
}

/// One of the image's panels, above one another on one time axis.
struct Pane<'a> {
    weight: u32,
    legend: Vec<Key<'a>>,
    layers: Vec<Layer<'a>>,
    /// The lowest and highest value drawn.
    low: f64,
    high: f64,
    /// Room kept free of the values, above and below them.
    above: f64,
    below: f64,
}

/// What a panel draws, each value with its place among the slots shown.
enum Layer<'a> {
    Volume(Vec<(usize, f64)>),
    Candles(Vec<(usize, Bar)>),
    /// With its colour and its width.
    Line(Vec<(usize, f64)>, &'a str, f64),
    /// Filled from zero.
    Held(Vec<(usize, f64)>),
    /// The end of each slot, and its lowest.
    Falls(Vec<(usize, (f64, f64))>),
    Marks(Vec<Mark<'a>>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Bar {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
}

struct Mark<'a> {
    place: usize,
    fill: &'a Fill<'a>,
    price: f64,
    /// Whether it is before the first candle, after the last, or there are none.
    bare: bool,
}

/// One entry of a legend.
struct Key<'a> {
    sign: Sign,
    colour: &'a str,
    text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Sign {
    None,
    Line,
    Up,
    Down,
    Circle,
    Square,
    Diamond,
    /// A band with its edge at the top, and one with it at the bottom.
    Top,
    Bottom,
}

impl<'a> Pane<'a> {
    fn new(weight: u32) -> Self {
        Self {
            weight,
            legend: vec![],
            layers: vec![],
            low: f64::INFINITY,
            high: f64::NEG_INFINITY,
            above: 4.0,
            below: 4.0,
        }
    }

    fn key(&mut self, sign: Sign, colour: &'a str, text: impl Into<String>) {
        let text = text.into();
        self.legend.push(Key { sign, colour, text });
    }

    fn cover(&mut self, values: impl IntoIterator<Item = f64>) {
        for value in values {
            self.low = self.low.min(value);
            self.high = self.high.max(value);
        }
    }

    fn line(&mut self, points: Vec<(usize, f64)>, colour: &'a str, name: impl Into<String>) {
        self.cover(points.iter().map(|(_, value)| *value));
        self.key(Sign::Line, colour, name);
        self.layers.push(Layer::Line(points, colour, THIN));
    }
}

/// The values of `column` in `shown`, without its gaps.
fn points(column: &[Option<Decimal>], shown: &Range<usize>) -> Vec<(usize, f64)> {
    let values = column.get(shown.clone()).unwrap_or_default();
    let values = values.iter().enumerate();
    values
        .filter_map(|(place, value)| Some((place, number(*value.as_ref()?))))
        .collect()
}

/// `value` to about 16 digits, far finer than a pixel.
fn number(value: Decimal) -> f64 {
    value.to_f64().unwrap_or_default()
}

fn panels<'a>(
    series: &'a Series<'a>,
    shown: &Range<usize>,
    knows: impl Fn(&str) -> bool,
) -> Vec<Pane<'a>> {
    let mut panels = Vec::new();
    let mut price = price_panel(series, shown);
    let mut named: Vec<(&str, Pane<'_>)> = Vec::new();
    for (number, line) in series.indicators.iter().enumerate() {
        let indicator = line.indicator;
        let given = indicator.colour.as_deref().map(str::trim);
        let given = given.filter(|colour| plain_colour(colour) && knows(colour));
        let colour = given.unwrap_or(LINES[(number + 1) % LINES.len()]);
        let points = line.points.iter();
        let points = points
            .filter(|(slot, _)| shown.contains(slot))
            .map(|(slot, value)| (slot - shown.start, *value))
            .collect();
        let panel = match &indicator.panel {
            Panel::Price => price.get_or_insert_with(|| Pane::new(28)),
            Panel::Named(name) => {
                let at = named.iter().position(|(known, _)| known == name);
                let at = at.unwrap_or_else(|| {
                    let mut panel = Pane::new(6);
                    panel.key(Sign::None, "", name.as_str());
                    named.push((name, panel));
                    named.len() - 1
                });
                &mut named[at].1
            }
        };
        panel.line(points, colour, indicator.name.as_str());
    }
    panels.extend(price);
    panels.extend(named.into_iter().map(|(_, panel)| panel));

    if !series.quantity.is_empty() {
        let mut panel = Pane::new(5);
        // Nothing was held before the first sample, which a merged place has to know.
        let held = series.quantity[shown.clone()]
            .iter()
            .map(|held| held.map_or(0.0, number));
        let held: Vec<_> = held.enumerate().collect();
        panel.cover([0.0]);
        panel.cover(held.iter().map(|(_, value)| *value));
        panel.key(Sign::Square, HELD, "Position");
        panel.layers.push(Layer::Held(held));
        panels.push(panel);
    }
    if !series.pnl.is_empty() || !series.total.is_empty() {
        let mut panel = Pane::new(8);
        let asset = &series.asset;
        if !series.total.is_empty() {
            let name = format!("Total PnL, {asset}");
            let points = points(&series.total, shown);
            panel.cover(points.iter().map(|(_, value)| *value));
            panel.key(Sign::Line, LINES[1], name);
            // Under the instrument's own, and to be seen where they are the same, as they are when
            // it is the only one traded.
            let width = if series.pnl.is_empty() { THIN } else { 3.0 };
            panel.layers.push(Layer::Line(points, LINES[1], width));
        }
        if !series.pnl.is_empty() {
            let name = format!("PnL, {asset}");
            panel.line(points(&series.pnl, shown), LINES[0], name);
        }
        panels.push(panel);
    }
    if !series.drawdown.is_empty() {
        let mut panel = Pane::new(5);
        let falls = series.drawdown[shown.clone()].iter().enumerate();
        let falls: Vec<_> = falls
            .filter_map(|(place, fall)| {
                let fall = fall.as_ref()?;
                Some((place, (-number(fall.end), -number(fall.worst))))
            })
            .collect();
        if !falls.is_empty() {
            panel.cover([0.0]);
        }
        panel.cover(falls.iter().map(|(_, (_, worst))| *worst));
        panel.below = 16.0;
        let name = format!("Drawdown of the total, {}", series.asset);
        panel.key(Sign::Square, FALL, name);
        panel.layers.push(Layer::Falls(falls));
        panels.push(panel);
    }
    panels
}

/// The candles or price line, with the fills on it.
fn price_panel<'a>(series: &'a Series<'a>, shown: &Range<usize>) -> Option<Pane<'a>> {
    if series.candles.is_empty() && series.price.is_empty() {
        return None;
    }
    let mut panel = Pane::new(28);
    let first = series.slots.first_candle;
    let candles = series.candles.iter().enumerate();
    let candles = || {
        let placed = candles.clone().map(|(at, candle)| (at + first, candle));
        placed
            .filter(|(slot, _)| shown.contains(slot))
            .map(|(slot, candle)| (slot - shown.start, candle))
    };
    let bars: Vec<_> = candles()
        .map(|(place, candle)| {
            let [open, high, low, close] =
                [candle.open, candle.high, candle.low, candle.close].map(number);
            let bar = Bar {
                open,
                high,
                low,
                close,
            };
            (place, bar)
        })
        .collect();
    let volume: Vec<_> = candles()
        .filter_map(|(place, candle)| Some((place, number(candle.volume?))))
        .collect();
    if !volume.is_empty() {
        panel.layers.push(Layer::Volume(volume));
    }
    panel.cover(bars.iter().flat_map(|(_, bar)| [bar.low, bar.high]));
    panel.layers.push(Layer::Candles(bars));
    if !series.price.is_empty() {
        panel.line(points(&series.price, shown), LINES[0], "Price");
    }

    let candled = first..first + series.candles.len();
    let marks: Vec<_> = series
        .fills
        .iter()
        .filter(|fill| shown.contains(&fill.slot))
        .map(|fill| Mark {
            place: fill.slot - shown.start,
            fill,
            price: number(fill.booked.trade.price),
            bare: !candled.contains(&fill.slot),
        })
        .collect();
    panel.cover(marks.iter().filter(|mark| mark.bare).map(|mark| mark.price));
    let mut kinds: Vec<_> = marks.iter().map(|mark| kind(mark.fill)).collect();
    kinds.sort_unstable_by_key(|(buy, action)| (!buy, *action));
    kinds.dedup();
    for (buy, action) in kinds {
        let (sign, colour) = sign(buy, action);
        let side = if buy { "Buy" } else { "Sell" };
        let did = match action {
            Action::Enter => "to enter",
            Action::Exit => "to exit",
            Action::Flip => "to flip",
            Action::None => "with no change",
        };
        panel.key(sign, colour, format!("{side} {did}"));
    }
    if !marks.is_empty() {
        (panel.above, panel.below) = (2.0 * MARK, 2.0 * MARK);
        panel.layers.push(Layer::Marks(marks));
    }
    Some(panel)
}

/// Whether a fill bought, and what it did. Fills of one kind share a marker.
fn kind(fill: &Fill<'_>) -> (bool, Action) {
    (fill.booked.trade.side == Side::Buy, fill.action)
}

/// How a kind of fill is marked, as the page marks it.
fn sign(buy: bool, action: Action) -> (Sign, &'static str) {
    let sign = match action {
        Action::Exit => Sign::Circle,
        Action::None => Sign::Square,
        Action::Enter | Action::Flip if buy => Sign::Up,
        Action::Enter | Action::Flip => Sign::Down,
    };
    let colour = match action {
        Action::Flip => FLIP,
        _ if buy => UP,
        _ => DOWN,
    };
    (sign, colour)
}

/// Whether `colour` is a colour in itself: not a reference to anything, inside the image or out,
/// nor a word that means none or another's.
fn plain_colour(colour: &str) -> bool {
    let allowed = |c: char| c.is_ascii_alphanumeric() || " #(),.%/+-".contains(c);
    let lower = colour.to_ascii_lowercase();
    let named = [
        "",
        "none",
        "currentcolor",
        "inherit",
        "initial",
        "unset",
        "revert",
        "revert-layer",
        "context-fill",
        "context-stroke",
    ];
    colour.chars().all(allowed)
        && !named.contains(&lower.as_str())
        && !lower.contains("url(")
        && !lower.contains("var(")
}

/// Where an entry of a legend is.
#[derive(Debug, PartialEq, Eq)]
struct Place {
    left: u32,
    /// Of its first line of text.
    line: u32,
    text: Vec<String>,
}

/// Where a panel is, and how its values are placed in it.
struct Frame {
    /// The top of its legend.
    top: u32,
    /// The top of its plot.
    plot: f64,
    height: f64,
    low: f64,
    high: f64,
    above: f64,
    below: f64,
    ticks: Vec<(f64, String)>,
    keys: Vec<Place>,
}

impl Frame {
    fn y(&self, value: f64) -> f64 {
        // In halves, since the whole range may be more than a number holds.
        let share = (self.high / 2.0 - value / 2.0) / (self.high / 2.0 - self.low / 2.0);
        self.plot + self.above + share * (self.height - self.above - self.below)
    }
}

struct Drawing<'a> {
    series: &'a Series<'a>,
    palette: Palette,
    size: (u32, u32),
    title: &'a str,
    header: Vec<(String, u32)>,
    /// The slots drawn, and how many of them share one place across the image.
    shown: Range<usize>,
    merged: usize,
    frames: Vec<Frame>,
    right: f64,
    step: f64,
    /// Whether any candle is drawn.
    candles: bool,
    /// Whether a marker with no count beside it stands for several fills.
    crowded: bool,
    out: String,
}

impl<'a> Drawing<'a> {
    fn new(
        chart: &'a Chart<'_>,
        series: &'a Series<'a>,
        options: &ImageOptions,
        shown: Range<usize>,
        panels: &[Pane<'_>],
    ) -> Result<Self, ChartError> {
        let (width, height) = options.size;
        let room = width - 2 * MARGIN;
        let header = header(&chart.title, series, options, &shown, room);
        let top = MARGIN + header.iter().map(|(_, size)| size + 5).sum::<u32>();

        let legends: Vec<_> = panels
            .iter()
            .map(|panel| legend(&panel.legend, room - AXIS_GUESS))
            .collect();
        let count = |items: usize| u32::try_from(items).unwrap_or(u32::MAX);
        let lines = |keys: &[Place]| {
            // A blank entry has no text, and still its sign.
            let end = |key: &Place| key.line + count(key.text.len().max(1));
            keys.last().map_or(0, end)
        };
        let fixed: u32 = legends
            .iter()
            .map(|keys| lines(keys) * LEADING + LEAST_PLOT + GAP)
            .sum();
        // Below the panels: the times, then the notes. How many bars are merged depends on what is
        // worked out below, so there is room for the longest notes there can be.
        let first = series.slots.first_candle;
        let candles = shown.start.max(first) < shown.end.min(first + series.candles.len());
        let notes = notes(candles, shown.len().max(2), shown.len(), true, width);
        let bottom = TIMES + count(notes.len()) * LEADING + MARGIN;
        let least = top.saturating_add(fixed).saturating_add(bottom);
        let spare = height.checked_sub(least).ok_or_else(|| {
            let view = series.name.clone();
            ChartError::ImageTooShort {
                view,
                height,
                least,
            }
        })?;

        let weights: u32 = panels.iter().map(|panel| panel.weight).sum();
        let mut at = top;
        let mut frames = Vec::with_capacity(panels.len());
        for (panel, keys) in panels.iter().zip(legends) {
            let plot = at + lines(&keys) * LEADING;
            let high = LEAST_PLOT + spare * panel.weight / weights;
            frames.push(frame(panel, at, plot, high, keys));
            at = plot + high + GAP;
        }
        let labels = frames.iter().flat_map(|frame| &frame.ticks);
        let axis = labels.map(|(_, label)| text_width(label, TEXT)).max();
        let right = room - (axis.unwrap_or(0) + 10).min(room / 2);

        let slots = shown.len();
        let fit = usize::try_from(right / LEAST_STEP).unwrap_or(1).max(1);
        let merged = slots.div_ceil(fit);
        let places = slots.div_ceil(merged);
        Ok(Self {
            series,
            palette: Palette::of(options.theme),
            size: options.size,
            title: &chart.title,
            header,
            shown,
            merged,
            frames,
            right: f64::from(MARGIN + right),
            step: f64::from(right) / f64::from(count(places)),
            candles,
            crowded: false,
            out: String::new(),
        })
    }

    /// The middle of the place that `place` is drawn at.
    fn x(&self, place: usize) -> f64 {
        let across = u32::try_from(place / self.merged).unwrap_or(u32::MAX);
        f64::from(MARGIN) + self.step * (f64::from(across) + 0.5)
    }

    fn draw(mut self, panels: &[Pane<'_>], doubts: &Doubts) -> String {
        if self.write(panels, doubts).is_err() {
            unreachable!("writing to a String never fails");
        }
        self.out
    }

    fn write(&mut self, panels: &[Pane<'_>], doubts: &Doubts) -> std::fmt::Result {
        let (width, height) = self.size;
        let Palette { back, text, .. } = self.palette;
        write!(
            self.out,
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{width}\" height=\"{height}\" \
             viewBox=\"0 0 {width} {height}\" role=\"img\" font-size=\"{TEXT}\" fill=\"{text}\" \
             font-family=\"system-ui, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif\">\n\
             <title>{}</title>\n<rect width=\"{width}\" height=\"{height}\" fill=\"{back}\"/>\n",
            escape(self.title),
        )?;
        let mut y = MARGIN;
        for (line, size) in std::mem::take(&mut self.header) {
            y += size;
            writeln!(
                self.out,
                "<text x=\"{MARGIN}\" y=\"{y}\" font-size=\"{size}\">{}</text>",
                escape(&line)
            )?;
            y += 5;
        }
        self.bands(doubts)?;
        self.times()?;
        let frames = std::mem::take(&mut self.frames);
        for (panel, frame) in panels.iter().zip(&frames) {
            self.axis(frame)?;
            self.legend(panel, frame)?;
            for layer in &panel.layers {
                self.layer(layer, frame, panel)?;
            }
        }
        self.diamonds(doubts, &frames)?;
        self.notes()?;
        self.out += "</svg>\n";
        Ok(())
    }

    /// `stretches` of `cause` as they are drawn: by their places across the image, which merged
    /// slots share.
    fn across(
        &self,
        cause: Cause,
        stretches: &[(usize, usize)],
    ) -> impl Iterator<Item = (usize, usize)> + use<> {
        let merged = self.merged;
        let places = stretches.iter();
        let places = places.map(|(first, last)| (first / merged, last / merged));
        let drawn = doubt::joined(places, cause).into_iter();
        // Back to the first slot of each, which is what is placed.
        drawn.map(move |(first, last)| (first * merged, last * merged))
    }

    /// Behind everything else, what lasts: a tint over every panel, with a solid edge at its top or
    /// its bottom, so that no colour has to be told from another, nor a narrow one from the back.
    fn bands(&mut self, doubts: &Doubts) -> std::fmt::Result {
        for (cause, stretches) in doubts {
            let at_top = match cause.form() {
                Form::Top => true,
                Form::Bottom => false,
                Form::Diamond => continue,
            };
            let [mut tint, mut edge] = [String::new(), String::new()];
            for (first, last) in self.across(*cause, stretches) {
                let left = self.x(first) - self.step / 2.0;
                let wide = self.x(last) - self.x(first) + self.step;
                for frame in &self.frames {
                    let (top, tall) = (frame.plot, frame.height);
                    write!(tint, "M{left:.2} {top:.1}h{wide:.2}v{tall:.1}h-{wide:.2}z")?;
                    let top = if at_top { top } else { top + tall - EDGE };
                    write!(edge, "M{left:.2} {top:.1}h{wide:.2}v{EDGE}h-{wide:.2}z")?;
                }
            }
            let colour = self.palette.of_cause(*cause);
            self.filled(&tint, colour, &format!("{TINT}{CRISP}"))?;
            self.filled(&edge, colour, CRISP)?;
        }
        Ok(())
    }

    /// What is in doubt at one instant, at the top of the first panel. What cannot be read has a
    /// row of its own, so that neither kind hides the other.
    fn diamonds(&mut self, doubts: &Doubts, frames: &[Frame]) -> std::fmt::Result {
        let Some(first) = frames.first() else {
            return Ok(());
        };
        for (cause, stretches) in doubts {
            if cause.form() != Form::Diamond {
                continue;
            }
            let colour = self.palette.of_cause(*cause);
            let row = if *cause == Cause::Unread { 17.0 } else { 7.0 };
            for (place, _) in self.across(*cause, stretches) {
                self.shape(Sign::Diamond, (self.x(place), first.plot + row), colour)?;
            }
        }
        Ok(())
    }

    /// The scale of a panel at its right, with a line across at each value it names.
    fn axis(&mut self, frame: &Frame) -> std::fmt::Result {
        let (left, right) = (MARGIN, self.right);
        let Palette { line, soft, .. } = self.palette;
        let bottom = frame.plot + frame.height;
        let mut across = format!("M{left} {bottom:.1}H{right:.1}");
        let mut labels = String::new();
        for (value, label) in &frame.ticks {
            let y = frame.y(*value);
            write!(across, "M{left} {y:.1}H{right:.1}")?;
            write!(
                labels,
                "<text x=\"{:.1}\" y=\"{:.1}\">{label}</text>",
                right + 6.0,
                y + 4.0
            )?;
        }
        writeln!(self.out, "<path d=\"{across}\" stroke=\"{line}\"/>")?;
        if !labels.is_empty() {
            writeln!(self.out, "<g fill=\"{soft}\">{labels}</g>")?;
        }
        Ok(())
    }

    fn legend(&mut self, panel: &Pane<'_>, frame: &Frame) -> std::fmt::Result {
        for (key, place) in panel.legend.iter().zip(&frame.keys) {
            let (x, y) = (MARGIN + place.left, frame.top + place.line * LEADING + TEXT);
            let middle = (f64::from(x) + 5.0, f64::from(y) - 4.0);
            if key.sign == Sign::Line {
                let from = middle.0 - 5.0;
                self.stroke(&format!("M{from:.1} {:.1}h10", middle.1), key.colour, 2.0)?;
            } else {
                self.shape(key.sign, middle, key.colour)?;
            }
            let x = if key.sign == Sign::None { x } else { x + 14 };
            for (line, text) in (0_u32..).zip(&place.text) {
                let (y, text) = (y + line * LEADING, escape(text));
                writeln!(self.out, "<text x=\"{x}\" y=\"{y}\">{text}</text>")?;
            }
        }
        Ok(())
    }

    fn stroke(&mut self, path: &str, colour: &str, width: f64) -> std::fmt::Result {
        if path.is_empty() {
            return Ok(());
        }
        writeln!(
            self.out,
            "<path d=\"{path}\" fill=\"none\" stroke=\"{colour}\" stroke-width=\"{width}\" \
             stroke-linejoin=\"round\"/>"
        )
    }

    fn filled(&mut self, path: &str, colour: &str, more: &str) -> std::fmt::Result {
        if path.is_empty() {
            return Ok(());
        }
        writeln!(self.out, "<path d=\"{path}\" fill=\"{colour}\"{more}/>")
    }

    fn shape(&mut self, sign: Sign, (x, y): (f64, f64), colour: &str) -> std::fmt::Result {
        let path = match sign {
            Sign::None | Sign::Line => return Ok(()),
            Sign::Up => format!("M{x:.1} {:.1}l4 7h-8z", y - 3.5),
            Sign::Down => format!("M{x:.1} {:.1}l4 -7h-8z", y + 3.5),
            Sign::Square => format!("M{:.1} {:.1}h7v7h-7z", x - 3.5, y - 3.5),
            Sign::Diamond => format!("M{x:.1} {:.1}l4 4l-4 4l-4 -4z", y - 4.0),
            Sign::Top | Sign::Bottom => {
                let (left, top) = (x - 5.0, y - 5.0);
                self.filled(&format!("M{left:.1} {top:.1}h10v10h-10z"), colour, TINT)?;
                let top = if sign == Sign::Top {
                    top
                } else {
                    y + 5.0 - EDGE
                };
                format!("M{left:.1} {top:.1}h10v{EDGE}h-10z")
            }
            Sign::Circle => {
                let left = x - 3.5;
                format!("M{left:.1} {y:.1}a3.5 3.5 0 1 0 7 0a3.5 3.5 0 1 0 -7 0z")
            }
        };
        self.filled(&path, colour, "")
    }

    fn layer(&mut self, layer: &Layer<'_>, frame: &Frame, panel: &Pane<'_>) -> std::fmt::Result {
        match layer {
            Layer::Volume(volumes) => self.volume(volumes, frame),
            Layer::Candles(bars) => self.candles(bars, frame),
            Layer::Line(points, colour, width) => self.line(points, colour, *width, frame),
            Layer::Held(held) => self.held(held, frame),
            Layer::Falls(falls) => self.falls(falls, frame),
            Layer::Marks(marks) => {
                let bars = panel.layers.iter().find_map(|layer| match layer {
                    Layer::Candles(bars) => Some(bars.as_slice()),
                    _ => None,
                });
                self.marks(marks, bars.unwrap_or_default(), frame)
            }
        }
    }

    /// A box around the place of `place`, `share` of it wide.
    fn block(
        &self,
        path: &mut String,
        place: usize,
        share: f64,
        top: f64,
        bottom: f64,
    ) -> std::fmt::Result {
        let wide = (self.step * share).max(1.0);
        let (left, tall) = (self.x(place) - wide / 2.0, bottom - top);
        write!(path, "M{left:.2} {top:.1}h{wide:.2}v{tall:.1}h-{wide:.2}z")
    }

    /// Boxes from zero: solid as far as what was held all through a place, and faint on to the most
    /// it came to, so that merging does not show a position closed in between as held.
    fn held(&mut self, held: &[(usize, f64)], frame: &Frame) -> std::fmt::Result {
        let zero = frame.y(0.0);
        let [mut all, mut some] = [String::new(), String::new()];
        for (place, values) in groups(held, self.merged) {
            let [low, high] = extremes(values.iter().map(|(_, value)| *value));
            let (top, bottom) = (frame.y(high.max(0.0)), frame.y(low.min(0.0)));
            // Between these it was held all along. They meet at zero if it was ever flat or turned.
            let (over, under) = (frame.y(low.max(0.0)), frame.y(high.min(0.0)));
            for (throughout, top, bottom) in [
                (true, over, zero),
                (true, zero, under),
                (false, top, over),
                (false, under, bottom),
            ] {
                let path = if throughout { &mut all } else { &mut some };
                if bottom > top {
                    self.block(path, place, 1.0, top, bottom)?;
                }
            }
        }
        self.filled(&all, HELD, CRISP)?;
        let faint = format!(" fill-opacity=\"0.4\"{CRISP}");
        self.filled(&some, HELD, &faint)
    }

    fn volume(&mut self, volumes: &[(usize, f64)], frame: &Frame) -> std::fmt::Result {
        // What the merged candles traded together, as one longer candle would say.
        let sums: Vec<_> = groups(volumes, self.merged)
            .map(|(place, values)| (place, values.iter().map(|(_, value)| value).sum::<f64>()))
            .collect();
        let most = sums.iter().map(|(_, sum)| *sum).fold(0.0, f64::max);
        let (bottom, tall) = (frame.plot + frame.height, frame.height * 0.15);
        let mut path = String::new();
        for (place, sum) in sums {
            if sum > 0.0 {
                self.block(&mut path, place, 0.7, bottom - tall * sum / most, bottom)?;
            }
        }
        self.filled(&path, "#8a93a0", " fill-opacity=\"0.35\"")
    }

    fn candles(&mut self, bars: &[(usize, Bar)], frame: &Frame) -> std::fmt::Result {
        let [mut up, mut down] = [String::new(), String::new()];
        for (place, bars) in groups(bars, self.merged) {
            let Some(bar) = merge(bars) else { continue };
            let path = if bar.close < bar.open {
                &mut down
            } else {
                &mut up
            };
            let (x, high, low) = (self.x(place), frame.y(bar.high), frame.y(bar.low));
            let wick = low - high;
            write!(path, "M{:.2} {high:.1}h1v{wick:.1}h-1z", x - 0.5)?;
            let top = frame.y(bar.open.max(bar.close));
            let bottom = frame.y(bar.open.min(bar.close)).max(top + 1.0);
            self.block(path, place, 0.7, top, bottom)?;
        }
        self.filled(&up, UP, "")?;
        self.filled(&down, DOWN, "")
    }

    fn line(
        &mut self,
        points: &[(usize, f64)],
        colour: &str,
        width: f64,
        frame: &Frame,
    ) -> std::fmt::Result {
        let mut path = String::new();
        let mut drawn = 0;
        for (place, values) in groups(points, self.merged) {
            let x = self.x(place);
            for value in turns(values) {
                let to = if path.is_empty() { 'M' } else { 'L' };
                write!(path, "{to}{x:.1} {:.1}", frame.y(value))?;
                drawn += 1;
            }
        }
        if drawn == 1
            && let Some((place, value)) = points.first()
        {
            // A line of one point would not show.
            let at = (self.x(*place), frame.y(*value));
            return self.shape(Sign::Circle, at, colour);
        }
        self.stroke(&path, colour, width)
    }

    fn falls(&mut self, falls: &[(usize, (f64, f64))], frame: &Frame) -> std::fmt::Result {
        let zero = frame.y(0.0);
        let mut path = String::new();
        for (place, falls) in groups(falls, self.merged) {
            // As the candles of the page: a body down to where it ended, and a wick to the worst.
            let end = falls.last().map_or(0.0, |(_, (end, _))| *end);
            let [worst, _] = extremes(falls.iter().map(|(_, (_, worst))| *worst));
            if end < 0.0 {
                self.block(&mut path, place, 1.0, zero, frame.y(end))?;
            }
            if worst < end {
                let tall = frame.y(worst) - zero;
                write!(
                    path,
                    "M{:.2} {zero:.1}h1v{tall:.1}h-1z",
                    self.x(place) - 0.5
                )?;
            }
        }
        self.filled(&path, FALL, CRISP)?;

        let worst = falls
            .iter()
            .filter(|(_, (_, worst))| *worst < 0.0)
            .min_by(|(_, (_, one)), (_, (_, other))| one.total_cmp(other));
        if let Some((place, (_, worst))) = worst {
            let label = format!("worst {}", significant(*worst));
            let half = f64::from(text_width(&label, TEXT)) / 2.0;
            let least = f64::from(MARGIN) + half;
            let x = self.x(*place).min(self.right - half).max(least);
            let y = frame.y(*worst) + 12.0;
            writeln!(
                self.out,
                "<text x=\"{x:.1}\" y=\"{y:.1}\" text-anchor=\"middle\">{label}</text>"
            )?;
        }
        Ok(())
    }

    /// Fills of one kind at one place share a marker, with their count where there is room.
    fn marks(
        &mut self,
        marks: &[Mark<'_>],
        bars: &[(usize, Bar)],
        frame: &Frame,
    ) -> std::fmt::Result {
        let mut candles = BTreeMap::new();
        for (place, bars) in groups(bars, self.merged) {
            candles.insert(place / self.merged, merge(bars));
        }
        let mut shared: BTreeMap<_, Vec<&Mark<'_>>> = BTreeMap::new();
        for mark in marks {
            let (buy, action) = kind(mark.fill);
            let key = (mark.place / self.merged, buy, action);
            shared.entry(key).or_default().push(mark);
        }
        let mut stacked: BTreeMap<_, f64> = BTreeMap::new();
        for ((across, buy, action), fills) in shared {
            // Clear of the candle, if there is one, and of the price of each fill outside it.
            let candle = candles.get(&across).copied().flatten();
            let candle = candle.iter().flat_map(|candle| [candle.low, candle.high]);
            let bare = fills.iter().filter(|fill| fill.bare).map(|fill| fill.price);
            let [low, high] = extremes(candle.chain(bare.clone()));
            let above = stacked.entry((across, buy)).or_insert(0.0);
            let away = MARK * (*above + 0.8);
            *above += 1.0;
            let x = self.x(across * self.merged);
            // Kept inside the panel, however many there are.
            let y = if buy {
                (frame.y(low) + away).min(frame.plot + frame.height - 4.0)
            } else {
                (frame.y(high) - away).max(frame.plot + 4.0)
            };
            let [lowest, highest] = extremes(bare);
            if lowest <= highest {
                let soft = self.palette.soft;
                for price in [lowest, highest] {
                    let at = frame.y(price);
                    let dot = format!("M{:.1} {:.1}h2v2h-2z", x - 1.0, at - 1.0);
                    self.filled(&dot, soft, "")?;
                }
            }
            let (sign, colour) = sign(buy, action);
            self.shape(sign, (x, y), colour)?;
            if fills.len() > 1 {
                let count = format!("×{}", fills.len());
                if f64::from(text_width(&count, TEXT)) + 2.0 * MARK <= self.step {
                    let (x, y) = (x + 6.0, y + 4.0);
                    writeln!(self.out, "<text x=\"{x:.1}\" y=\"{y:.1}\">{count}</text>")?;
                } else {
                    self.crowded = true;
                }
            }
        }
        Ok(())
    }

    /// Times below the last panel, with a line up through all of them.
    fn times(&mut self) -> std::fmt::Result {
        let (Some(first), Some(last)) = (self.frames.first(), self.frames.last()) else {
            return Ok(());
        };
        let (top, bottom) = (first.plot, last.plot + last.height);
        let times = &self.series.slots.times[self.shown.clone()];
        let places = times.len().div_ceil(self.merged);
        // The close of the last bar merged into each place.
        let close = |across: usize| {
            let last = ((across + 1) * self.merged).min(times.len()) - 1;
            times[last]
        };
        // The widest label is a date and time.
        let wide = f64::from(text_width("2026-01-05 14:31:00.000", TEXT)) + 16.0;
        let mut every = 1;
        while self.step * f64::from(u32::try_from(every).unwrap_or(u32::MAX)) < wide {
            every += 1;
        }
        let named: Vec<_> = (every / 2..places).step_by(every).collect();
        let named = if named.is_empty() { vec![0] } else { named };
        let least = named.windows(2).map(|two| close(two[1]) - close(two[0]));
        let format = time_format(least.min(), named.iter().map(|across| close(*across)));

        let Palette { line, soft, .. } = self.palette;
        let [mut lines, mut labels] = [String::new(), String::new()];
        for across in named {
            // Its label is clear of the left edge: the first one named is half of `wide` or more from
            // it, or in the middle of an image of one place.
            let x = self.x(across * self.merged);
            write!(lines, "M{x:.1} {top:.1}V{bottom:.1}")?;
            let label = Timestamp::from_millisecond(close(across))
                .map(|time| time.strftime(format).to_string())
                .unwrap_or_default();
            let y = bottom + 15.0;
            write!(labels, "<text x=\"{x:.1}\" y=\"{y:.1}\">{label}</text>")?;
        }
        writeln!(self.out, "<path d=\"{lines}\" stroke=\"{line}\"/>")?;
        writeln!(
            self.out,
            "<g fill=\"{soft}\" text-anchor=\"middle\">{labels}</g>"
        )
    }

    /// What a reader has to know, at the bottom.
    fn notes(&mut self) -> std::fmt::Result {
        let lines = notes(
            self.candles,
            self.merged,
            self.shown.len(),
            self.crowded,
            self.size.0,
        );
        let bottom = self.size.1 - MARGIN;
        let soft = self.palette.soft;
        for (line, note) in (0_u32..).zip(lines.iter().rev()) {
            let y = bottom - line * LEADING;
            writeln!(
                self.out,
                "<text x=\"{MARGIN}\" y=\"{y}\" fill=\"{soft}\">{note}</text>"
            )?;
        }
        Ok(())
    }
}

/// The lines below the panels of an image `width` wide. `crowded` when a marker with no count
/// stands for several fills.
fn notes(candles: bool, merged: usize, slots: usize, crowded: bool, width: u32) -> Vec<String> {
    let mut notes = Vec::new();
    if merged > 1 {
        notes.push(if candles {
            format!(
                "Each candle is {merged} of the {slots} bars merged, with their highest and lowest \
                 values."
            )
        } else {
            format!(
                "Every {merged} of the {slots} instants are drawn as one, with their highest and \
                 lowest values."
            )
        });
    }
    let several = if crowded {
        "A marker can stand for several fills. "
    } else {
        ""
    };
    notes.push(format!("{several}Times are UTC."));
    let lines = notes.iter();
    lines
        .flat_map(|note| wrap(note, width - 2 * MARGIN, TEXT))
        .collect()
}

/// The lines above the panels, each with its size: the title, what is shown, and its figures.
fn header(
    title: &str,
    series: &Series<'_>,
    options: &ImageOptions,
    shown: &Range<usize>,
    room: u32,
) -> Vec<(String, u32)> {
    let time = |slot: usize| {
        let time = series.slots.times.get(slot).copied().unwrap_or_default();
        Timestamp::from_millisecond(time)
            .map(|time| time.strftime("%Y-%m-%d %H:%M:%S").to_string())
            .unwrap_or_default()
    };
    let (first, last) = (time(shown.start), time(shown.end - 1));
    let figures = series.figures.iter();
    let figures: Vec<_> = figures
        .map(|(name, value)| format!("{name}: {value}"))
        .collect();
    // Never broken before the dot, which would begin a line with it.
    let mut figures = figures.join("\u{a0}· ");
    if options.range.is_some() && !figures.is_empty() {
        figures = format!("Of the whole run: {figures}");
    }
    let sized = |text: &str, size| {
        let lines = wrap(text, room, size).into_iter();
        lines.map(move |line| (line, size))
    };
    sized(title, TITLE)
        .chain(sized(&format!("{} · {first} to {last}", series.name), TEXT))
        .chain(sized(&figures, TEXT))
        .collect()
}

/// `text` in lines no wider than `room`, broken at spaces where it can be.
fn wrap(text: &str, room: u32, size: u32) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in text.split_inclusive(' ') {
        if !line.is_empty() && text_width(&line, size) + text_width(word.trim_end(), size) > room {
            lines.push(std::mem::take(&mut line));
        }
        for letter in word.chars() {
            if letter != ' ' && text_width(&line, size) + letter_width(letter, size) > room {
                lines.push(std::mem::take(&mut line));
            }
            line.push(letter);
        }
    }
    lines.push(line);
    lines.retain(|line| !line.trim().is_empty());
    lines
}

/// Where each entry of a legend goes. One too long for a line has as many as it needs to itself.
fn legend(keys: &[Key<'_>], room: u32) -> Vec<Place> {
    // The sign before the text, and what keeps it from the next entry.
    const AROUND: u32 = 30;
    let (mut left, mut line) = (0, 0);
    keys.iter()
        .map(|key| {
            let wide = text_width(&key.text, TEXT) + AROUND;
            if left > 0 && left + wide > room {
                (left, line) = (0, line + 1);
            }
            let text = wrap(&key.text, room - AROUND, TEXT);
            let more = u32::try_from(text.len())
                .unwrap_or(u32::MAX)
                .saturating_sub(1);
            let place = Place { left, line, text };
            line += more;
            // One of several lines is wider than the room, so the next entry starts a line.
            left += wide;
            place
        })
        .collect()
}

/// About how wide `text` is, and seldom too little: the font is the reader's, so it is not known.
fn text_width(text: &str, size: u32) -> u32 {
    let widths = text.chars().map(|letter| letter_width(letter, size));
    widths.fold(0, u32::saturating_add)
}

fn letter_width(letter: char, size: u32) -> u32 {
    let tenths = match letter {
        ' ' | '.' | ',' | ':' | '\'' | '|' | 'i' | 'j' | 'l' => 3,
        'm' | 'w' | 'M' | 'W' | '%' | '@' => 9,
        'A'..='Z' => 7,
        letter if letter.is_ascii() => 6,
        _ => 10,
    };
    (size * tenths).div_ceil(10)
}

fn frame(panel: &Pane<'_>, top: u32, plot: u32, height: u32, keys: Vec<Place>) -> Frame {
    // One value leaves a range of nothing. With none there is nothing to place, and no scale to
    // name values on.
    let (mut low, mut high) = (panel.low, panel.high);
    let empty = low > high;
    if empty {
        (low, high) = (0.0, 1.0);
    }
    // Numbers below the least positive normal one have too few digits left to place anything by.
    let least = (low.abs().max(high.abs()) * 1e-9).max(f64::MIN_POSITIVE);
    if high - low <= least {
        let around = if high.abs() <= f64::MIN_POSITIVE {
            1.0
        } else {
            high.abs() * 0.01
        };
        (low, high) = ((low - around).max(f64::MIN), (high + around).min(f64::MAX));
    }
    let height = f64::from(height);
    // The least plot is not much more than what the markers want.
    let most = height / 4.0;
    let mut below = panel.below.min(most);
    let volume = panel
        .layers
        .iter()
        .any(|layer| matches!(layer, Layer::Volume(_)));
    if volume {
        below += height * 0.15;
    }
    Frame {
        top,
        plot: f64::from(plot),
        height,
        low,
        high,
        above: panel.above.min(most),
        below,
        ticks: if empty {
            vec![]
        } else {
            ticks(low, high, (height / 28.0).clamp(1.0, 50.0))
        },
        keys,
    }
}

/// Round values from `low` to `high`, about `count` of them and at least two, with their labels.
/// `count` is at most 50.
fn ticks(low: f64, high: f64, count: f64) -> Vec<(f64, String)> {
    // Divided first, since the whole range may be more than a number holds, as it still is for a
    // `count` of one.
    let rough = (high / count - low / count).min(f64::MAX);
    let unit = 10_f64.powf(rough.log10().floor());
    let steps = [1.0, 2.0, 5.0, 10.0].map(|times| times * unit);
    let within = |step: f64| {
        // An amount is seldom round to its last digit: one of -199.99999 still reaches -200.
        let hair = step * 1e-6;
        let (low, high) = ((low - hair).max(f64::MIN), (high + hair).min(f64::MAX));
        let first = (low / step).ceil();
        std::iter::successors(Some(first), |at| Some(at + 1.0))
            .map(move |at| at * step)
            .take_while(move |value| *value <= high)
            .take(100)
    };
    // One value alone does not say how far another is, so a scale has two or more. The last step is
    // at most half of the range, which always holds two.
    let step = steps
        .into_iter()
        .find(|step| *step >= rough && step.is_finite());
    let step = step
        .into_iter()
        .chain([5.0, 2.0, 1.0].map(|times| times * unit))
        .find(|step| within(*step).nth(1).is_some())
        .unwrap_or(unit / 2.0);

    // As many decimal places as the step has.
    let mut places = 0;
    let mut scaled = step;
    while scaled < 0.999 && places <= MOST_PLACES {
        scaled *= 10.0;
        places += 1;
    }
    let largest = low.abs().max(high.abs());
    // And of a value written as a power of ten, as many as tell one from the next.
    let mut digits = 0;
    let mut told = step;
    let first_digit = 10_f64.powf(largest.log10().floor());
    while told < first_digit * 0.999 && digits < MOST_PLACES {
        told *= 10.0;
        digits += 1;
    }
    within(step)
        .map(|value| {
            // Not "-0".
            let value = if value.abs() < step / 2.0 { 0.0 } else { value };
            let label = if largest >= 1e15 || places > MOST_PLACES {
                format!("{value:.digits$e}")
            } else {
                format!("{value:.places$}")
            };
            (value, label)
        })
        .collect()
}

/// `value` to six significant digits, without needless zeros.
fn significant(value: f64) -> String {
    let decimal = Decimal::from_f64_retain(value).and_then(|value| value.round_sf(6));
    decimal.map_or_else(
        || format!("{value:e}"),
        |value| value.normalize().to_string(),
    )
}

/// How to write times that are at least `apart` milliseconds from each other.
fn time_format(apart: Option<i64>, mut times: impl Iterator<Item = i64>) -> &'static str {
    const SECOND: i64 = 1_000;
    const MINUTE: i64 = 60 * SECOND;
    const DAY: i64 = 24 * 60 * MINUTE;
    if apart.is_some_and(|apart| apart >= DAY) {
        "%Y-%m-%d"
    } else if times.all(|time| time % MINUTE == 0) {
        "%m-%d %H:%M"
    } else if apart.is_none_or(|apart| apart >= SECOND) {
        "%m-%d %H:%M:%S"
    } else {
        "%m-%d %H:%M:%S%.3f"
    }
}

/// `values` in runs that share a place when `merged` slots do, each with the first slot of it.
fn groups<T>(values: &[(usize, T)], merged: usize) -> impl Iterator<Item = (usize, &[(usize, T)])> {
    values
        .chunk_by(move |(one, _), (other, _)| one / merged == other / merged)
        .filter_map(|run| Some((run.first()?.0, run)))
}

fn extremes(values: impl Iterator<Item = f64>) -> [f64; 2] {
    values.fold([f64::INFINITY, f64::NEG_INFINITY], |[low, high], value| {
        [low.min(value), high.max(value)]
    })
}

/// The one candle that says what `bars` do together. `None` of none.
fn merge(bars: &[(usize, Bar)]) -> Option<Bar> {
    let ((_, first), (_, last)) = (bars.first()?, bars.last()?);
    let [low, _] = extremes(bars.iter().map(|(_, bar)| bar.low));
    let [_, high] = extremes(bars.iter().map(|(_, bar)| bar.high));
    Some(Bar {
        open: first.open,
        high,
        low,
        close: last.close,
    })
}

/// The first, lowest, highest and last of `values`, in their order and each once.
fn turns(values: &[(usize, f64)]) -> Vec<f64> {
    let numbered = || values.iter().map(|(_, value)| *value).enumerate();
    let by = |(_, one): &(usize, f64), (_, other): &(usize, f64)| one.total_cmp(other);
    let mut turns: Vec<_> = [
        numbered().next(),
        numbered().min_by(by),
        numbered().max_by(by),
        numbered().next_back(),
    ]
    .into_iter()
    .flatten()
    .collect();
    turns.sort_by_key(|(at, _)| *at);
    turns.dedup_by_key(|(at, _)| *at);
    turns.into_iter().map(|(_, value)| value).collect()
}

/// `text` as XML text, or the value of an attribute.
fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for letter in text.chars() {
        match letter {
            '&' => escaped += "&amp;",
            '<' => escaped += "&lt;",
            '>' => escaped += "&gt;",
            '"' => escaped += "&quot;",
            '\'' => escaped += "&#39;",
            // XML has no way to write these.
            '\0'..='\u{8}' | '\u{b}' | '\u{c}' | '\u{e}'..='\u{1f}' | '\u{fffe}' | '\u{ffff}' => {
                escaped.push('\u{fffd}');
            }
            letter => escaped.push(letter),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scale_names_round_values() {
        for (low, high, count, labels) in [
            (0.0, 10.0, 5.0, vec!["0", "2", "4", "6", "8", "10"]),
            (99.1, 103.9, 4.0, vec!["100", "102"]),
            (-250.0, 90.0, 4.0, vec!["-200", "-100", "0"]),
            // Steps of 200 would name only zero.
            (-150.0, 100.0, 2.0, vec!["-100", "0", "100"]),
            // Within a hair of a round value at both ends.
            (
                -199.999_999,
                99.999_999,
                3.0,
                vec!["-200", "-100", "0", "100"],
            ),
            (-199.99, 99.99, 3.0, vec!["-100", "0"]),
            // As would any of whole units.
            (0.1, 1.6, 1.4, vec!["0.5", "1.0", "1.5"]),
            (0.0, 0.004, 2.0, vec!["0.000", "0.002", "0.004"]),
            // The round step would name nothing in it, so a finer one does.
            (101.0, 149.0, 1.0, vec!["120", "140"]),
            (
                1e12,
                3e12,
                2.0,
                vec!["1000000000000", "2000000000000", "3000000000000"],
            ),
        ] {
            let ticks = ticks(low, high, count);
            let named: Vec<_> = ticks.iter().map(|(_, label)| label.as_str()).collect();
            assert_eq!(named, labels, "{low} to {high}");
        }
    }

    #[test]
    fn one_value_has_room_around_it() {
        for value in [0.0, 5.0, -5.0, 1e15] {
            let mut panel = Pane::new(1);
            panel.cover([value]);
            let frame = frame(&panel, 0, 10, 100, vec![]);
            assert!(frame.low < value && value < frame.high, "{value}");
            assert!((frame.y(value) - 60.0).abs() < 1.0, "{value}");
            assert!(!frame.ticks.is_empty(), "{value}");
        }
        // With no value there is nothing to name, and a scale would be made up.
        assert!(frame(&Pane::new(1), 0, 10, 100, vec![]).ticks.is_empty());
    }

    #[test]
    fn any_number_has_a_place() {
        for values in [
            [f64::MIN, f64::MAX],
            [f64::MAX, f64::MAX],
            [f64::MIN, f64::MIN],
            [1e308, -1e308],
            [0.0, f64::MIN_POSITIVE],
            [0.0, 5e-324],
            [-5e-324, 0.0],
            [1e-323, 1e-323],
            [3e-308, 3e-308],
            [1e-300, 2e-300],
        ] {
            // The lower one has room for one value by its height, and still names two.
            for height in [100, 30] {
                let mut panel = Pane::new(1);
                panel.cover(values);
                let frame = frame(&panel, 0, 10, height, vec![]);
                let plot = 10.0..=10.0 + f64::from(height);
                for value in values {
                    let y = frame.y(value);
                    assert!(plot.contains(&y), "{values:?} {y}");
                }
                assert!(frame.ticks.len() > 1, "{values:?} {height}");
                for (value, label) in &frame.ticks {
                    assert!(plot.contains(&frame.y(*value)), "{values:?}");
                    assert!(label.len() < 24, "{values:?} {label}");
                }
            }
        }
    }

    #[test]
    fn values_of_many_digits_have_a_power_of_ten() {
        let labels = |low, high| -> Vec<_> {
            let ticks = ticks(low, high, 2.0).into_iter();
            ticks.map(|(_, label)| label).collect()
        };
        assert_eq!(labels(0.0, 2e15), ["0e0", "1e15", "2e15"]);
        assert_eq!(
            labels(0.0, 2e14),
            ["0", "100000000000000", "200000000000000"]
        );
        // As many digits as tell one from the next.
        assert_eq!(labels(1e20, 1.02e20), ["1.00e20", "1.01e20", "1.02e20"]);
        assert_eq!(
            labels(0.0, 2e-15),
            [
                "0.000000000000000",
                "0.000000000000001",
                "0.000000000000002"
            ]
        );
        assert_eq!(labels(0.0, 2e-16), ["0e0", "1e-16", "2e-16"]);
    }

    #[test]
    fn a_line_turns_at_its_first_lowest_highest_and_last() {
        let turns = |values: &[f64]| {
            let numbered: Vec<_> = values.iter().copied().enumerate().collect();
            super::turns(&numbered)
        };
        assert_eq!(turns(&[3.0, 9.0, 4.0, 1.0, 2.0]), [3.0, 9.0, 1.0, 2.0]);
        assert_eq!(turns(&[1.0, 2.0, 3.0]), [1.0, 3.0]);
        assert_eq!(turns(&[7.0]), [7.0]);
        assert!(turns(&[]).is_empty());
    }

    #[test]
    fn merged_candles_open_with_the_first_and_close_with_the_last() {
        let bar = |open, high, low, close| Bar {
            open,
            high,
            low,
            close,
        };
        let bars = [
            (0, bar(5.0, 6.0, 4.0, 5.5)),
            (1, bar(5.5, 9.0, 5.0, 6.0)),
            (2, bar(6.0, 7.0, 1.0, 2.0)),
        ];
        assert_eq!(merge(&bars), Some(bar(5.0, 9.0, 1.0, 2.0)));
        assert_eq!(merge(&[]), None);
    }

    #[test]
    fn slots_share_a_place_in_runs_from_the_first() {
        let values = [(1, 'a'), (2, 'b'), (3, 'c'), (8, 'd')];
        let runs: Vec<_> = groups(&values, 3)
            .map(|(place, run)| (place, run.len()))
            .collect();
        assert_eq!(runs, [(1, 2), (3, 1), (8, 1)]);
        assert_eq!(groups(&values, 1).count(), 4);
    }

    #[test]
    fn text_is_broken_at_spaces_or_within_a_long_word() {
        // Each letter is 6 wide and a space 3.
        assert_eq!(wrap("aa bb cc", 30, 10), ["aa bb ", "cc"]);
        assert_eq!(wrap("aaaaaaa b", 30, 10), ["aaaaa", "aa b"]);
        assert_eq!(wrap("aa bb", 600, 10), ["aa bb"]);
        assert!(wrap("", 30, 10).is_empty());
        assert!(wrap("  ", 30, 10).is_empty());
    }

    #[test]
    fn notes_stay_within_the_image() {
        for (candles, crowded) in [(true, true), (true, false), (false, true), (false, false)] {
            for width in [300, 420, 1_200] {
                let lines = notes(candles, 1_000, 250_000, crowded, width);
                let whole = lines.concat();
                assert!(whole.contains("1000 of the 250000") && whole.ends_with("Times are UTC."));
                assert_eq!(whole.contains("several fills"), crowded);
                let room = width - 2 * MARGIN;
                assert!(
                    lines
                        .iter()
                        .all(|line| text_width(line.trim_end(), TEXT) <= room)
                );
            }
        }
        assert_eq!(notes(true, 1, 9, false, 300), ["Times are UTC."]);
    }

    #[test]
    fn a_legend_goes_on_in_a_new_line() {
        let key = |text: &str| Key {
            sign: Sign::Line,
            colour: UP,
            text: text.to_owned(),
        };
        let places = |keys: &[Key<'_>], room| -> Vec<_> {
            let places = legend(keys, room).into_iter();
            places
                .map(|place| (place.left, place.line, place.text.len()))
                .collect()
        };
        // Each entry takes 30 more than its text, of 8 a letter.
        let keys = [key("aa"), key("aa"), key("aa")];
        assert_eq!(places(&keys, 92), [(0, 0, 1), (46, 0, 1), (0, 1, 1)]);
        assert_eq!(places(&keys, 91), [(0, 0, 1), (0, 1, 1), (0, 2, 1)]);
        assert!(legend(&[], 92).is_empty());
        // One of 160 with room for 70 has three lines to itself, broken where it must be.
        let keys = [key("aa"), key(&"a".repeat(20)), key("aa"), key("")];
        assert_eq!(
            places(&keys, 100),
            [(0, 0, 1), (0, 1, 3), (0, 4, 1), (46, 4, 0)]
        );
    }

    #[test]
    fn times_are_as_exact_as_they_differ() {
        const MINUTE: i64 = 60_000;
        let format = |apart, times: &[i64]| time_format(apart, times.iter().copied());
        let day = 24 * 60 * MINUTE;
        assert_eq!(format(Some(day), &[1, day + 1]), "%Y-%m-%d");
        assert_eq!(format(Some(day - MINUTE), &[0, day]), "%m-%d %H:%M");
        assert_eq!(format(None, &[MINUTE]), "%m-%d %H:%M");
        assert_eq!(format(Some(1_000), &[0, 1_000]), "%m-%d %H:%M:%S");
        assert_eq!(format(None, &[1_000]), "%m-%d %H:%M:%S");
        assert_eq!(format(Some(999), &[0, 999]), "%m-%d %H:%M:%S%.3f");
    }

    #[test]
    fn an_amount_has_six_digits() {
        assert_eq!(significant(-540.746_612), "-540.747");
        assert_eq!(significant(-200.0), "-200");
        assert_eq!(significant(-0.001_234_567), "-0.00123457");
        assert_eq!(significant(-1e300), "-1e300");
    }

    #[test]
    fn a_marker_says_which_side_and_what_it_did() {
        for (buy, action, expected) in [
            (true, Action::Enter, (Sign::Up, UP)),
            (false, Action::Enter, (Sign::Down, DOWN)),
            (true, Action::Exit, (Sign::Circle, UP)),
            (false, Action::Exit, (Sign::Circle, DOWN)),
            (true, Action::Flip, (Sign::Up, FLIP)),
            (false, Action::Flip, (Sign::Down, FLIP)),
            (true, Action::None, (Sign::Square, UP)),
            (false, Action::None, (Sign::Square, DOWN)),
        ] {
            assert_eq!(sign(buy, action), expected);
        }
    }
}
