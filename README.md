# rustrade

A Rust ecosystem for building algorithmic trading systems.

[![MIT licensed][mit-badge]][mit-url]
[![Crates.io][crates-badge]][crates-url]
[![docs.rs][docs-badge]][docs-url]
[![Alpaca Integration][alpaca-badge]][alpaca-url]
[![Alpaca Weekly][alpaca-weekly-badge]][alpaca-weekly-url]

[mit-badge]: https://img.shields.io/badge/license-MIT-blue.svg
[mit-url]: https://github.com/Niqnil/rustrade/blob/main/LICENSE
[crates-badge]: https://img.shields.io/crates/v/rustrade.svg
[crates-url]: https://crates.io/crates/rustrade
[docs-badge]: https://img.shields.io/docsrs/rustrade
[docs-url]: https://docs.rs/rustrade
[alpaca-badge]: https://github.com/Niqnil/rustrade/actions/workflows/alpaca-integration.yml/badge.svg
[alpaca-url]: https://github.com/Niqnil/rustrade/actions/workflows/alpaca-integration.yml
[alpaca-weekly-badge]: https://github.com/Niqnil/rustrade/actions/workflows/alpaca-weekly.yml/badge.svg
[alpaca-weekly-url]: https://github.com/Niqnil/rustrade/actions/workflows/alpaca-weekly.yml

## Overview

rustrade is a collection of Rust libraries for live-trading, paper-trading, and backtesting. It provides:

* **Indexed state**: Engine state kept in indexed collections, with constant-time lookups.
* **Robust**: Strongly typed and thread-safe.
* **Customisable**: Plug-and-play Strategy and RiskManager components.
* **Scalable**: Multithreaded architecture leveraging Tokio for async I/O.

### Crates

| Crate | Description |
|-------|-------------|
| [`rustrade`][rustrade-crate] | Algorithmic trading engine with state management |
| [`rustrade-data`][rustrade-data-crate] | Stream public market data from exchanges |
| [`rustrade-execution`][rustrade-execution-crate] | Stream account data and execute orders |
| [`rustrade-instrument`][rustrade-instrument-crate] | Exchange, instrument, and asset data structures |
| [`rustrade-integration`][rustrade-integration-crate] | Low-level REST/WebSocket integration framework |
| [`rustrade-pricing`][rustrade-pricing-crate] | Option pricing: American and European prices, implied volatility and Greeks |
| [`rustrade-chart`][rustrade-chart-crate] | Charts of a recorded run: interactive HTML, SVG and PNG |

[rustrade-crate]: https://crates.io/crates/rustrade
[rustrade-data-crate]: https://crates.io/crates/rustrade-data
[rustrade-execution-crate]: https://crates.io/crates/rustrade-execution
[rustrade-instrument-crate]: https://crates.io/crates/rustrade-instrument
[rustrade-integration-crate]: https://crates.io/crates/rustrade-integration
[rustrade-pricing-crate]: https://crates.io/crates/rustrade-pricing
[rustrade-chart-crate]: https://crates.io/crates/rustrade-chart

### Supported Exchanges

| Exchange | Market Data | Execution | Notes |
|----------|-------------|-----------|-------|
| **Binance** | ✅ Spot, USD-M Futures | ✅ Spot, Margin (cross/isolated) | WebSocket + REST |
| **Alpaca** | ✅ Equities (IEX/SIP), Crypto, Options | ✅ Equities, Options, Crypto | WebSocket + REST |
| **Hyperliquid** | ✅ Perps, Spot | ✅ Perps, Spot | WebSocket + REST |
| **Interactive Brokers** | ✅ Equities, Futures, Options | ✅ Equities, Futures, Options, Forex | TWS/Gateway API |
| **Bitfinex** | ✅ Spot | ❌ | WebSocket |
| **BitMEX** | ✅ Perpetual | ❌ | WebSocket |
| **Bybit** | ✅ Spot, Perpetual | ❌ | WebSocket |
| **Coinbase** | ✅ Spot | ❌ | WebSocket |
| **Gate.io** | ✅ Spot, Futures, Perpetual, Options | ❌ | WebSocket |
| **Kraken** | ✅ Spot | ❌ | WebSocket |
| **OKX** | ✅ Spot, Futures, Perpetual, Options | ❌ | WebSocket |

An exchange with no execution client is market-data only. See
[`rustrade-data`](rustrade-data/README.md) for the exact connector types and subscription
kinds each one serves, and [`rustrade-execution`](rustrade-execution/README.md) for the order
types each execution client accepts.

### Data Providers

| Provider | Asset Classes | Notes |
|----------|---------------|-------|
| **Massive** | Stocks, Crypto, Forex, Options, Futures | Historical + live streaming (Futures historical only) |
| **Databento** | Equities, Futures, Options | Nanosecond precision, DBN format |
| **London Strategic Edge** | FX, Crypto, Equities/ETFs (US, UK, Europe, Canada), Options, Futures proxies, CFDs, Prediction markets (Kalshi; history only), Macroeconomic series | Live ticks, historical candles, option prints and Greeks, verified exports. ⚠️ Data is **not redistributable**; organisations need a licence |
| **ThetaData** | US Options, Stocks, Indices, Interest rates | Historical quotes, bars, open interest and snapshots, through the local Theta Terminal. ⚠️ Data is **not redistributable** |
| **Alpha Vantage** | Stocks | Earnings releases (coming and past), cash dividends with declaration dates, stock splits. ⚠️ Personal, non-commercial use only |
| **SEC EDGAR** | US Stocks | Past earnings releases from company filings |
| **Cboe** | Indices (VIX family), VX futures | Index history, VX expiries and daily settlements, from Cboe's public files. ⚠️ Personal, non-commercial use only |
| **US Treasury** | Interest rates | Daily par yield curve (constant maturity rates) from 1990; no account or key |
| **Federal Reserve** | Monetary policy events | FOMC meeting calendar and statement release times; no account or key |

> **⚠️ London Strategic Edge data is NOT redistributable, and organisations need a licence.**
> This integration's *code* is MIT like the rest of the repository; the *data* it retrieves is
> not. The provider's licence allows an account's data for its holder's own personal use: their
> own research, their own trading and training their own models. Supplying, showing or publishing
> the data to anyone else, in any form, or running a product or service on it, needs the
> provider's licence, as does use by or for a company, fund or other organisation. Do not commit
> retrieved data, publish it as fixtures or example datasets, or re-serve it.
> Licence: <https://londonstrategicedge.com/licence>. Terms: <https://londonstrategicedge.com/terms>

> **⚠️ ThetaData data is NOT redistributable.** ThetaData's individual plans license the data for
> personal, non-commercial use only, and its terms forbid reproducing, distributing or publishing
> it. Do not commit retrieved data, publish it as fixtures or example datasets, or re-serve it.
> Terms: <https://www.thetadata.net/terms-and-conditions>

## Quick Start

Add to your `Cargo.toml`:

```toml
[dependencies]
rustrade = "0.28"
rustrade-data = { version = "0.28", features = ["hyperliquid"] }
rustrade-execution = { version = "0.28", features = ["binance"] }
```

See the [examples](https://github.com/Niqnil/rustrade/tree/main/rustrade/examples) for complete working code.

## Minimum Supported Rust Version

Rust 1.95 or later.

## Dependency Security

rustrade is a library, so your build resolves its dependencies itself: this repository's
`Cargo.lock` and Cargo settings do not reach your project. This repository waits 7 days before it
takes any new dependency release, because most malicious releases are found and yanked within
hours. That protects only its own builds. For the same protection in yours, set a minimum release
age in your Cargo config (Cargo 1.100 or later; older Cargo ignores the key):

```toml
# ~/.cargo/config.toml, or .cargo/config.toml in your project
[registry]
global-min-publish-age = "7 days"
```

If you build an application, commit its `Cargo.lock` as well, so a dependency changes only when
you update it.

## Disclaimer

This software is for educational purposes only. USE THE SOFTWARE AT YOUR OWN RISK. THE AUTHORS AND ALL AFFILIATES ASSUME NO RESPONSIBILITY FOR YOUR TRADING RESULTS.

## Fork Attribution

This project is a fork of [barter-rs](https://github.com/barter-rs/barter-rs), originally developed by Just A Stream, Inc. and the Barter Ecosystem Contributors. See [NOTICE](NOTICE) for full attribution.

Fork history:
- Original: [barter-rs/barter-rs](https://github.com/barter-rs/barter-rs)
- Intermediate: [Niqnil/barter-rs](https://github.com/Niqnil/barter-rs)
- Current: [Niqnil/rustrade](https://github.com/Niqnil/rustrade)

## Getting Help

Check the [API Documentation](https://docs.rs/rustrade). If your question isn't answered there, open a [Discussion](https://github.com/Niqnil/rustrade/discussions) on GitHub.

## Contributing

Contributions welcome! Please open a PR targeting the `develop` branch. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT License. See [LICENSE](LICENSE).
