# rustrade-chart

Draws a recorded [rustrade](https://github.com/Niqnil/rustrade) run as one interactive HTML file,
or as SVG and PNG images: candles with the run's fills on them, volume, position, PnL after fees and
carry, and drawdown, on one time axis.

The file needs no server and no network. The script that draws it and all its data are inside, and
it forbids itself any request. TradingView's logo on the chart is a link to their site.

## Features

- **Every instrument in one file.** A selector shows one at a time, and the total PnL and drawdown
  in each quote asset.
- **Fills on the candles.** Arrows for entries, circles for exits. Point at one for its time, price,
  size, fee and the position it left.
- **Outages.** Where a live or paper run's market data or account stream was down, or fills may be
  missing, every panel is shaded, and a diamond marks where the position differed from the venue's.
  Point at either for what happened and when.
- **Your own indicators.** Any named series, over the price or in a panel of its own. The crate
  computes none, so what is drawn is what the strategy used.
- **Nothing thinned out.** The file holds every candle given. A view above the limit
  (`Chart::with_max_bars`) is an error, not a shorter chart. Zoomed out, the browser merges
  neighbouring candles to draw them, and shows each again when zoomed in. For a long run on fine
  data, record with an interval (`RecordingOptions::with_interval`): the total PnL has a bar
  for every instant recorded, however long the candles are.
- **Light and dark**, as the browser is set.
- **Images too.** `Chart::to_svg` draws one instrument, or the total, for a report. `Chart::to_png`
  does with the `png` feature, in a font installed on the machine. A run with more bars than fit has
  neighbours merged, keeping their highs and lows, and the image says so. `ImageOptions` sets the
  size, the theme and the time range.

## Quick start

```toml
[dependencies]
rustrade-chart = "0.28"
```

Record the run: `BacktestArgsConstant::with_recording` for a backtest, `SystemBuild::with_recording`
for a live or paper one, or a `Recorder` beside a loop of your own, such as a `SimStepper`'s. Then:

```rust,ignore
let html = Chart::new(&recording)
    .with_title("Breakout, January")
    .with_candles(btc, candles)
    .with_indicator(btc, Indicator::new("SMA 20", Panel::Price, averages))
    .to_html()?;
std::fs::write("run.html", html)?;
```

For an image instead:

```rust,ignore
let svg = chart.to_svg(View::Instrument(btc), &ImageOptions::default())?;
```

Three complete programs on made-up prices, from this repository:

```sh
# An ordinary backtest
cargo run -p rustrade-chart --example chart_a_backtest -- backtest.html
# A loop of your own, with indicators
cargo run -p rustrade-chart --example chart_a_run -- run.html
# A run whose streams went down
cargo run -p rustrade-chart --example chart_an_outage -- outage.html
```

Each writes an image instead to a path that ends in `.svg`, or with `--features png` in `.png`.

## Before you share a file

It holds the candles it draws and the run's fill prices, and anyone who has the file can read them
out of it. Some data providers let you share a chart but not the data behind it, so check your
provider's terms first.

If the run gave up reading some fills, the HTML file also holds the reason as it was recorded, which
can be the text of an error from the venue or from its client.

An image holds only what it shows. From an SVG of few bars, though, their prices can be worked out
nearly exactly.

## Browsers

Any current version of Chrome, Edge, Firefox or Safari. The file unpacks its data with the
browser's `DecompressionStream`, which Safari has had since 16.4 and Firefox since 113.

## Licence

This crate's own code is under the MIT licence. It carries, and each HTML file it writes embeds, an
unmodified copy of [Lightweight Charts™](https://www.tradingview.com/lightweight-charts/), Copyright
(c) TradingView, Inc., under the Apache License 2.0
([licence](assets/lightweight-charts/LICENSE), [notice](assets/lightweight-charts/NOTICE)). Its
licence asks for a notice and a link to TradingView where a chart is shown, and for a copy of the
licence. The files have all three.
