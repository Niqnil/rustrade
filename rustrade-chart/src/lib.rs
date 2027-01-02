#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
#![warn(
    unused,
    clippy::cognitive_complexity,
    unused_crate_dependencies,
    unused_extern_crates,
    clippy::unused_self,
    missing_debug_implementations,
    missing_docs,
    rust_2018_idioms
)]

//! # Rustrade-Chart
//! Draws a recorded run as one interactive HTML file, or as SVG and PNG images: candles with the
//! run's fills on them, the position, the PnL after fees and carry, and its drawdown, on one time
//! axis.
//!
//! A [`Chart`] takes a [`Recording`](rustrade::recording::Recording), the candles to draw and any
//! indicators, and [`to_html`](Chart::to_html) returns the file's content. The file needs no server
//! and no network: the script that draws it and all its data are inside, and it forbids itself any
//! request. The one way out of it is TradingView's logo on the chart, a link to their site.
//! Followed from a file served by a web server, the link names that server and the file's path.
//!
//! ```no_run
//! use rustrade::recording::Recording;
//! use rustrade_chart::{Chart, Indicator, Panel};
//! use rustrade_data::subscription::candle::Candle;
//! use rustrade_instrument::instrument::InstrumentIndex;
//! # fn averages(_: &[Candle]) -> Vec<(jiff::Timestamp, f64)> { vec![] }
//!
//! fn write(recording: &Recording, candles: Vec<Candle>) -> Result<(), Box<dyn std::error::Error>> {
//!     let btc = InstrumentIndex::new(0);
//!     let average = Indicator::new("SMA 20", Panel::Price, averages(&candles));
//!     let html = Chart::new(recording)
//!         .with_title("Breakout, January")
//!         .with_candles(btc, candles)
//!         .with_indicator(btc, average)
//!         .to_html()?;
//!     std::fs::write("run.html", html)?;
//!     Ok(())
//! }
//! ```
//!
//! # What the file shows
//!
//! A selector lists the run's views, one at a time on screen:
//! - **One for each quote asset with any PnL:** the PnL of every instrument quoted in it, and its
//!   drawdown, at each instant recorded.
//! - **One for each instrument** given candles or indicators, or that the run traded or held: its
//!   price, volume, fills, position and PnL, beside the total PnL and drawdown of its quote asset.
//!   Without candles, its price is that of its fills and position samples.
//!
//! What the figures mean is what the recording says: see
//! [What the PnL is](rustrade::recording#what-the-pnl-is). Times are UTC.
//!
//! # How time is drawn
//!
//! A candle is drawn at its close, and stands for the time since the one before it closed. So a
//! fill is marked on the candle it happened in, one made between two sessions on the first candle
//! after it, and one before the first candle or after the last in a place of its own. Its exact
//! time is in the text shown when the pointer is on the candle. The position and PnL drawn at a
//! candle are those at its close, and its drawdown is also the worst within it. A position opened
//! and closed within one candle therefore shows in the fills and not in the position.
//!
//! A run recorded with an [interval](rustrade::recording::RecordingOptions::with_interval) has at
//! most one sample for each, at the last instant in it that changed anything. On candles shorter
//! than the interval, the position, PnL and drawdown therefore change once an interval, some
//! candles after the fill that changed them.
//!
//! An instrument's view runs from its first candle, fill, sample or mark to its last. Without
//! candles, the points of its indicators count too. What the total PnL did before and after is only
//! in the view of the quote asset.
//!
//! # Where a run may be wrong or incomplete
//!
//! A live or paper run's streams can go down, and its recording says when:
//! [`Recording::marks`](rustrade::recording::Recording::marks). The chart shows that behind the
//! candles and in every panel, with a legend, and in the HTML file with the details where the
//! pointer is.
//! - **Market data down:** a band with a solid edge at its top. No prices came, so an open position
//!   kept its last one, and a flat PnL says nothing of the market. Candles given from a history may
//!   show what the run missed.
//! - **Account stream down, or fills may be missing:** a band with a solid edge at its bottom. The
//!   position and the PnL are of the fills the run knew of. It is also over a span of fills that
//!   recovery gave up reading.
//! - **Position differed from the venue's:** a diamond at the top, where the two were compared.
//!   They may have differed for longer.
//! - **A mark this version cannot read:** a grey diamond, a row lower, in every view. Usually a
//!   later version of the library recorded it. A damaged one looks the same.
//!
//! An instrument's view has the marks that concern that instrument. The total PnL drawn in it is of
//! every instrument quoted in the asset, and what concerns only the others is not marked there. The
//! total's own view has the marks of them all.
//!
//! A part with no mark is not known to be complete: see the
//! [limits of a recording](rustrade::recording#limits).
//!
//! A view without candles has a place only for each instant recorded, so an outage in which nothing
//! was recorded is two bars wide there, however long it lasted.
//!
//! Each view holds the text of its own marks, so a file of many instruments grows with the number
//! of instruments times the number of marks.
//!
//! # Images
//!
//! [`Chart::to_svg`] draws one [`View`] as an SVG image, for a report or a page of your own, and
//! `Chart::to_png` as a PNG, with the crate's `png` feature:
//!
//! ```no_run
//! use rustrade_chart::{Chart, ChartError, ImageOptions, Theme, View};
//! use rustrade_instrument::instrument::InstrumentIndex;
//!
//! fn draw(chart: &Chart<'_>) -> Result<String, ChartError> {
//!     let options = ImageOptions::default()
//!         .with_size(1600, 900)
//!         .with_theme(Theme::Dark);
//!     chart.to_svg(View::Instrument(InstrumentIndex::new(0)), &options)
//! }
//! ```
//!
//! It has the panels and the marks the HTML file has, with a legend in place of the text shown at
//! the pointer.
//!
//! An image has room for a few hundred bars, so in a longer view neighbours are merged, and the
//! image says how many. A merged candle has the first one's open, the last one's close, the highest
//! high, the lowest low and the volume of all. A line passes through the highest and lowest value
//! of the bars merged, and a drawdown reaches the worst. A position is solid as far as it was held
//! throughout, and faint up to the most it was. Fills of one kind on one bar share a marker, with
//! their count where there is room, and otherwise a note.
//! [`ImageOptions::with_range`] shows part of the run, with each bar on its own when they fit.
//!
//! # Large runs
//!
//! Nothing is thinned out of the HTML file: it holds a value for every candle given. A view with more bars
//! than [`Chart::with_max_bars`] allows is an error, never a shorter chart, and that method says
//! how to have fewer. The browser unpacks only the view on screen, so the limit is on each view,
//! not on the file.
//!
//! When there are more candles than pixels, the browser merges neighbours to draw them, and shows
//! them all again when zoomed in. Merged candles and drawdowns keep their extremes. A merged line,
//! such as the PnL, shows one value for each merged group, the one furthest from where it ends. A
//! line with a value on only some of the bars is merged once even the widest gap between two of its
//! values is thinner than a pixel, so none that can be told from the next is lost.
//!
//! # Data licences
//!
//! The file holds the candles it draws and the run's fill prices, and anyone who has the file can
//! read them out of it. Some data providers let you share a chart but not the data behind it. If
//! yours forbids passing its data on, sharing the file may be a breach: check the terms first.
//!
//! Where fills were given up, the HTML file also holds the reason as it was recorded, which can be
//! the text of an error from the venue or from its client. An image does not.
//!
//! An image holds what it shows and no more. In an SVG that is the place of each candle drawn, from
//! which its prices can be worked out nearly exactly when the image is of few bars. A PNG gives them
//! only as finely as its pixels.
//!
//! # Lightweight Charts
//!
//! The HTML file is drawn by [Lightweight Charts™](https://www.tradingview.com/lightweight-charts/),
//! Copyright (c) TradingView, Inc., under the Apache License 2.0. This crate carries an unmodified
//! copy, and each file it writes embeds it. Its licence asks for a notice and a link to TradingView
//! where the chart is shown, and for a copy of the licence. The file has all three, so leave them
//! in if you change it. The images are drawn without it.

// Silence unused_crate_dependencies for dev-dependencies used only by the examples and `tests/`.
#[cfg(test)]
use {rustrade_integration as _, tokio as _};

mod chart;
mod doubt;
mod encode;
mod image;
mod page;
#[cfg(feature = "png")]
mod png;
mod series;
mod slots;
mod view;

pub use chart::{Chart, ChartError, DEFAULT_MAX_BARS, ImageOptions, Indicator, Panel, Theme, View};
