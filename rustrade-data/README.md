# rustrade-data

Integration library for streaming public market data from exchanges and data providers.

## Supported Exchanges

Binance, Bitfinex, Bitmex, Bybit, Coinbase, Gate.io, Kraken and OKX are always available. The other
exchanges and the data providers are each behind a Cargo feature, none enabled by default:
`alpaca`, `alpha-vantage`, `cboe`, `databento`, `federal-reserve`, `hyperliquid`, `ibkr`, `lse`
(`lse-parquet` adds Parquet export decoding), `massive`, `sec-edgar`, `thetadata` and `us-treasury`.

| Exchange | Constructor | InstrumentKinds | SubscriptionKinds |
|:--------:|:-----------:|:---------------:|:-----------------:|
| **BinanceSpot** | `BinanceSpot::default()` | Spot | PublicTrades, OrderBooksL1, OrderBooksL2, Candles |
| **BinanceFuturesUsd** | `BinanceFuturesUsd::default()` | Perpetual | PublicTrades, OrderBooksL1, OrderBooksL2 |
| **BinanceFuturesUsdMarket** | `BinanceFuturesUsdMarket::default()` | Perpetual | Liquidations, Candles |
| **Bitfinex** | `Bitfinex` | Spot | PublicTrades |
| **Bitmex** | `Bitmex` | Perpetual | PublicTrades |
| **BybitSpot** | `BybitSpot::default()` | Spot | PublicTrades, OrderBooksL1, OrderBooksL2 |
| **BybitPerpetualsUsd** | `BybitPerpetualsUsd::default()` | Perpetual | PublicTrades, OrderBooksL1, OrderBooksL2 |
| **Coinbase** | `Coinbase` | Spot | PublicTrades |
| **GateioSpot** | `GateioSpot::default()` | Spot | PublicTrades |
| **GateioFuturesUsd** | `GateioFuturesUsd::default()` | Future | PublicTrades |
| **GateioFuturesBtc** | `GateioFuturesBtc::default()` | Future | PublicTrades |
| **GateioPerpetualsUsd** | `GateioPerpetualsUsd::default()` | Perpetual | PublicTrades |
| **GateioPerpetualsBtc** | `GateioPerpetualsBtc::default()` | Perpetual | PublicTrades |
| **GateioOptions** | `GateioOptions::default()` | Option | PublicTrades |
| **Kraken** | `Kraken` | Spot | PublicTrades, OrderBooksL1 |
| **Okx** | `Okx` | Spot, Future, Perpetual, Option | PublicTrades |
| **Hyperliquid** | `Hyperliquid::default()` | Perpetual | PublicTrades, OrderBooksL2 |
| **HyperliquidSpot** | `HyperliquidSpot::default()` | Spot | PublicTrades, OrderBooksL2 |
| **IBKR** | `IbkrMarketStream::init(config, contracts, subscriptions, options).await` | Spot, Future, Option | PublicTrades, Quotes (with trading status), OrderBooksL1, OrderBooksL2, Candles, OptionGreeks |
| **AlpacaIex** | `AlpacaIex::default()`, with `AlpacaSubscriber` | Spot (Equities) | PublicTrades, Quotes, OrderBooksL1, TradingStatuses, PriceBands |
| **AlpacaSip** | `AlpacaSip::default()`, with `AlpacaSubscriber` | Spot (Equities) | PublicTrades, Quotes, OrderBooksL1, TradingStatuses, PriceBands |
| **AlpacaCrypto** | `AlpacaCrypto::default()`, with `AlpacaSubscriber` | Spot (Crypto) | PublicTrades, Quotes, OrderBooksL1 |
| **AlpacaOptionsClient** | `AlpacaOptionsClient::from_env()` | Option | Quotes, OptionGreeks (REST snapshots) |

> **Binance USD-M futures WebSocket tiers:** Binance routes futures streams across mutually-exclusive
> WebSocket tiers, so the typed `Streams` path splits them across two server types. `Liquidations`
> (`@forceOrder`) and `Candles` (`@continuousKline_`) are served only on the `/market` tier, exposed as
> `BinanceFuturesUsdMarket`; trades and order books stay on `BinanceFuturesUsd`. The `DynamicStreams` /
> `ExchangeId` path handles this routing automatically.

> **Hyperliquid coins:** Hyperliquid sends no data for a coin it does not list and then closes the
> connection, ending the other subscriptions on it. A `MarketDataInstrument` derives the coin from
> its asset names, which gets mixed-case perpetuals (`kPEPE`) and builder-deployed (HIP-3)
> perpetuals (`xyz:TSLA`) wrong, and names no spot pair but PURR/USDC unless its base is given
> as `@{index}`. Read the coins with `HyperliquidMeta::fetch(network, deployers)` and build
> instruments with `MarketInstrumentData::hyperliquid_perp` or `hyperliquid_spot`.

> **Authenticated feeds:** Alpaca, Massive and London Strategic Edge each take a subscriber that
> carries the credentials (`AlpacaSubscriber`, `MassiveSubscriber`, `LseSubscriber`, each with
> `new(credentials)` and `from_env()`). Clones of one subscriber share its connections, and each
> provider limits how many connections a key may hold. The `DynamicStreams` path does not build
> these subscribers: pass them in through `DynamicSubscribers::with_alpaca`, `with_massive` and
> `with_lse`, then call `DynamicStreams::init_with`.

## Data Providers

| Provider | Constructor | InstrumentKinds | SubscriptionKinds |
|:--------:|:-----------:|:---------------:|:-----------------:|
| **Massive** (REST) | `MassiveRestClient::from_env()` | Spot, Future, Option | PublicTrades, Quotes, Candles (historical) |
| **MassiveStocks** / **MassiveCrypto** / **MassiveOptions** | `MassiveStocks::default()` etc., with `MassiveSubscriber` | Spot (Equities, Crypto), Option | PublicTrades, Quotes, OrderBooksL1, Candles (1s, 1m) |
| **MassiveForex** | `MassiveForex::default()`, with `MassiveSubscriber` | Spot (FX) | Quotes, OrderBooksL1, Candles (1s, 1m) |
| **Databento** | `DatabentoHistorical` / `DatabentoLive` | Spot, Future, Option | PublicTrades, Quotes, Candles |
| **LseFx** | `LseFx::default()`, with `LseSubscriber` | Spot (FX) | PublicTrades, OrderBooksL1 |
| **LseCrypto** | `LseCrypto::default()`, with `LseSubscriber` | Spot (Crypto) | PublicTrades, OrderBooksL1 |
| **LseEquities** | `LseEquities::default()`, with `LseSubscriber` | Spot (US stocks, ETFs) | PublicTrades, OrderBooksL1 |
| **LseUkEquities** | `LseUkEquities::default()`, with `LseSubscriber` | Spot (UK stocks, quoted in pence) | PublicTrades, OrderBooksL1 |
| **LseEuEquities** | `LseEuEquities::default()`, with `LseSubscriber` | Spot (European stocks) | PublicTrades |
| **LseCaEquities** | `LseCaEquities::default()`, with `LseSubscriber` | Spot (Canadian stocks) | PublicTrades, OrderBooksL1 |
| **LseFutures** | `LseFutures::default()`, with `LseSubscriber` | Cfd (continuous front-month proxies) | PublicTrades, OrderBooksL1 |
| **LseCfd** | `LseCfd::default()`, with `LseSubscriber` | Cfd (indices, commodities, rates, volatility) | PublicTrades, OrderBooksL1 |
| **LseOptions** | `LseOptions::default()`, with `LseSubscriber` | Option (US equity and ETF contracts) | PublicTrades |
| **LSE history** | `LseClient::from_env()` | — | Candles, option prints, chains and Greeks, verified exports, macroeconomic series, Kalshi prediction markets (REST, not a subscription) |
| **Alpha Vantage** | `AlphaVantageClient::new(api_key)` | Spot (Equities) | Earnings releases (coming and past), cash dividends, stock splits (REST, not a subscription) |
| **SEC EDGAR** | `SecEdgarClient::new(user_agent)` | Spot (Equities) | Earnings releases (past; REST, not a subscription) |
| **Cboe** (public files) | `CboeClient::new()` | Indices, Future (VX) | VIX-family index history, VX expiries and daily settlements (REST, not a subscription) |
| **US Treasury** (public files) | `UsTreasuryClient::new()` | — | Daily par yield curve, from 1990 (REST, not a subscription) |
| **Federal Reserve** (public pages) | `FederalReserveClient::new()` | — | FOMC meeting calendar and statement release times (REST, not a subscription) |
| **ThetaData** (REST, via a running Theta Terminal) | `ThetaDataClient::new()` | Option, Spot (Equities), indices | Quotes, Candles, open interest, end-of-day, snapshots (historical; not a subscription) |

> **⚠️ London Strategic Edge data is NOT redistributable, and organisations need a licence.**
> This integration's *code* is MIT like the rest of the repository; the *data* it retrieves is
> not. The provider's licence allows an account's data for its holder's own personal use: their
> own research, their own trading and training their own models. Supplying, showing or publishing
> the data to anyone else, in any form, or running a product or service on it, needs the
> provider's licence, as does use by or for a company, fund or other organisation. Do not commit
> retrieved data, publish it as fixtures or example datasets, or re-serve it.
> Licence: <https://londonstrategicedge.com/licence>. Terms: <https://londonstrategicedge.com/terms>

> **The LSE feed has properties that will silently mislead if assumed away.** The live tick is a
> quote rather than a print (except on options), its volume is not a traded size on `LseFx` and
> `LseCfd`, European equity quotes are modelled and carry no size, the live feed has no replay or
> gap marker, and history is aggregated on request, so a window cut mid-period returns a fragment.
> See the `exchange::lse` module documentation before relying on any of it.

> **⚠️ Alpha Vantage data is for personal, non-commercial use.** Use by or for a firm, or giving
> others access to the data, needs a commercial licence from Alpha Vantage. Do not commit, publish
> or redistribute it. Terms: <https://www.alphavantage.co/terms_of_service/>

> **⚠️ ThetaData data is NOT redistributable.** ThetaData's individual plans license the data for
> personal, non-commercial use only, and its terms forbid reproducing, distributing or publishing
> it. Do not commit retrieved data, publish it as fixtures or example datasets, or re-serve it.
> Terms: <https://www.thetadata.net/terms-and-conditions>

> **⚠️ Cboe data is for personal, non-commercial use.** Cboe's website terms allow one copy for
> your personal non-commercial use; copying or storing it for others, redistributing it, or
> building a product, service or index from it needs Cboe's written consent. Do not commit
> retrieved data, publish it as fixtures or example datasets, or re-serve it.
> Terms: <https://www.cboe.com/terms/>

See the [workspace README](../README.md) for documentation, examples, and contributing guidelines.
