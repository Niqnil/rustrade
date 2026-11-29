#![allow(clippy::unwrap_used, clippy::expect_used)] // Example code: panics acceptable for demonstration

//! Live ticks from the London Strategic Edge WebSocket.
//!
//! # ⚠️ Licensing — the data is NOT redistributable
//!
//! This example's **code** is MIT-licensed like the rest of this repository. **The data it
//! retrieves is not.** London Strategic Edge's licence allows an account's data for its holder's
//! own personal use: their own research, trading and model training, and sharing charts and
//! results they produce. Supplying, showing, publishing or otherwise making the data available to
//! anyone else, in any form, or running a product or service on it, needs the provider's licence,
//! and so does use by or for an organisation.
//!
//! - Licence: <https://londonstrategicedge.com/licence>
//! - Terms: <https://londonstrategicedge.com/terms>
//!
//! In practice: do not commit what this prints to a public repository, do not publish it as
//! fixtures or an example dataset, and do not re-serve it.
//!
//! # Running
//!
//! ```bash
//! export LSE_API_KEY=...   # a free key comes with a free account
//! cargo run --example lse_market_data --features lse
//! ```
//!
//! Demonstrates:
//! - **One frame serving two subscription kinds.** The provider publishes a single data frame
//!   carrying a price, a bid, an ask and a size, so the same tick decodes as a `PublicTrade` or as
//!   an `OrderBookL1` depending only on which kind was subscribed.
//! - **Per-market provenance.** Each market family is its own connector, so `MarketEvent.exchange`
//!   says which one an event came from — worth having, because FX `volume` is not a traded size.
//! - **Two sockets, one connection each.** Crypto streams on the provider's London socket and FX on
//!   its data socket; every stream one subscriber and its clones open on a socket shares that
//!   socket's connection.
//!
//! # Properties worth knowing before you build on this
//!
//! - **The tick is a QUOTE, not a print.** Its `price` equals its `bid` on every sample taken. A
//!   `PublicTrade` decoded from it is a bid-side quote wearing a trade's shape, and its arrival is
//!   not evidence that a transaction occurred.
//! - **`volume` is real on some venues and not a traded size on others**, with no in-band signal
//!   separating them. `LseCrypto` and the equity connectors carry a genuine per-tick size;
//!   `LseFx` and `LseCfd` do not, so volume-weighted prices and size filters there are meaningless.
//! - **Identical consecutive ticks are genuine and are never de-duplicated.** Do not add a filter.
//! - **Both book levels carry a zero size.** The feed publishes bid and ask *prices* only.
//! - **No replay.** A reconnect resumes live; what was sent while disconnected is not recovered.
//!   Backfill from history through `LseClient`.
//! - **A free key holds one connection per socket.** A *separately built* subscriber for the same
//!   key, or another process using it, is refused with a connection-limit error.
//! - **Each connection holds 16 subscriptions** (the handshake reports the live figure). A symbol
//!   two streams hold — `BTC/USD` below, as a trade and as a top-of-book — costs one slot. A batch
//!   that would exceed the cap, names a symbol the socket does not offer, or names a listing its
//!   connector's socket does not stream is rejected before anything reaches the wire.

use futures::StreamExt;
use rustrade_data::{
    event::DataKind,
    exchange::lse::{LseCrypto, LseFx, live::LseSubscriber},
    streams::{
        Streams,
        consumer::MarketStreamResult,
        reconnect::{Event, stream::ReconnectingStream},
    },
    subscription::{book::OrderBooksL1, trade::PublicTrades},
};
use rustrade_instrument::instrument::market_data::{
    MarketDataInstrument, kind::MarketDataInstrumentKind,
};
use tracing::{info, warn};

#[tokio::main]
async fn main() {
    init_logging();

    let subscriber = LseSubscriber::from_env()
        .expect("set LSE_API_KEY - get a free key at https://londonstrategicedge.com/data");

    // Every `subscribe` below is handed a clone of one subscriber, which is what makes the streams
    // on each socket share that socket's one connection.

    let streams: Streams<MarketStreamResult<MarketDataInstrument, DataKind>> =
        Streams::builder_multi()
            .add(
                Streams::<PublicTrades>::builder()
                    .subscribe(
                        subscriber.clone(),
                        [
                            (
                                LseCrypto::default(),
                                "btc",
                                "usd",
                                MarketDataInstrumentKind::Spot,
                                PublicTrades,
                            ),
                            (
                                LseCrypto::default(),
                                "eth",
                                "usd",
                                MarketDataInstrumentKind::Spot,
                                PublicTrades,
                            ),
                        ],
                    )
                    // A second market family, on another socket: same frame, same decoder,
                    // different `MarketEvent.exchange` — and a `volume` that is not a traded size.
                    .subscribe(
                        subscriber.clone(),
                        [(
                            LseFx::default(),
                            "eur",
                            "usd",
                            MarketDataInstrumentKind::Spot,
                            PublicTrades,
                        )],
                    ),
            )
            .add(Streams::<OrderBooksL1>::builder().subscribe(
                subscriber,
                [
                    (
                        LseCrypto::default(),
                        "btc",
                        "usd",
                        MarketDataInstrumentKind::Spot,
                        OrderBooksL1,
                    ),
                    (
                        LseCrypto::default(),
                        "eth",
                        "usd",
                        MarketDataInstrumentKind::Spot,
                        OrderBooksL1,
                    ),
                ],
            ))
            .init()
            .await
            .unwrap();

    let mut joined_stream = streams
        .select_all()
        .with_error_handler(|error| warn!(?error, "MarketStream generated error"));

    while let Some(event) = joined_stream.next().await {
        // A reconnect is reported rather than hidden, so a consumer can tell a quiet market from a
        // dropped connection. What follows it is a fresh subscription; the gap is not replayed.
        let event = match event {
            Event::Reconnecting(exchange) => {
                warn!(%exchange, "MarketStream reconnecting");
                continue;
            }
            Event::Item(event) => event,
        };

        match &event.kind {
            DataKind::Trade(trade) => info!(
                exchange = %event.exchange,
                instrument = %event.instrument,
                time_exchange = %event.time_exchange,
                price = %trade.price,
                // Genuine on LseCrypto, not a traded size on LseFx: same field, same type.
                amount = %trade.amount,
                // Always empty, and always `None`: the feed publishes neither a trade identifier
                // nor an aggressor side, and neither is inferable from a quote.
                side = ?trade.side,
                "tick as trade"
            ),
            DataKind::OrderBookL1(l1) => info!(
                exchange = %event.exchange,
                instrument = %event.instrument,
                time_exchange = %event.time_exchange,
                best_bid = ?l1.best_bid.as_ref().map(|level| level.price),
                best_ask = ?l1.best_ask.as_ref().map(|level| level.price),
                // Both zero: the feed publishes no resting size. Do not read them as quantity.
                "tick as top-of-book"
            ),
            // Unreachable: this provider's WebSocket serves no other kind. There is no candle
            // channel at all — its candles are a REST-only product.
            other => warn!(kind = other.kind_name(), "unexpected DataKind"),
        }
    }
}

// Initialise an INFO `Subscriber` for `Tracing` Json logs and install it as the global default.
fn init_logging() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::filter::EnvFilter::builder()
                .with_default_directive(tracing_subscriber::filter::LevelFilter::INFO.into())
                .from_env_lossy(),
        )
        .with_ansi(cfg!(debug_assertions))
        .json()
        .init()
}
