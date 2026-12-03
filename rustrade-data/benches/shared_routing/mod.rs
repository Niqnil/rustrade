#![allow(clippy::unwrap_used, clippy::expect_used)] // Benchmark code: panics acceptable

//! The cost of routing a frame on a shared socket, next to a stream's own parse of it.
//!
//! On a shared socket (Alpaca, Massive, London Strategic Edge) one connection task reads every
//! frame to find which streams it belongs to, then hands each of them the raw text, which the
//! stream parses in full. Routing runs in that one task for every stream on the socket, so its
//! cost per frame bounds the socket's throughput, while each stream's parse runs in the stream's
//! own task.
//!
//! - `<venue>/route/<n>`: the shared connection's read of a frame of `n` trades, with no stream
//!   attached, so nothing is delivered: the routing parse alone, through the crate's own code.
//!   Each trade still reaches the lookup of the stream that would hold it, which a setup check
//!   confirms. Delivery is not timed: the tally of each stream's share of the frame, and the copy
//!   of the frame, or of a stream's part of it, sent to each stream. These are the router's other
//!   work per frame.
//! - `<venue>/stream/<n>`: the same frame decoded into the message type the venue's trade stream
//!   reads.
//!
//! Alpaca and Massive frames are arrays of events, so they are timed at 1, 10 and 100 trades per
//! frame; a London Strategic Edge frame holds one tick. Throughput is per trade. The frames are
//! synthetic, built to each venue's documented shape.

use criterion::{BenchmarkGroup, Criterion, Throughput, measurement::WallTime};
use rustrade_data::exchange::{
    alpaca::{self, trade::AlpacaTradeMessage},
    lse::{self, tick::LseMessage},
    massive::{
        self,
        message::{MassiveMessages, MassiveTrade},
    },
};
use rustrade_integration::protocol::websocket::WsMessage;
use serde::de::DeserializeOwned;
use std::{
    fmt,
    hint::black_box,
    sync::{Arc, Mutex},
};
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
};

criterion::criterion_main!(benchmark_shared_routing);

const ALPACA_TRADE: &str = r#"{"T":"t","S":"AAPL","i":123456,"x":"V","p":150.25,"s":100,"c":["@"],"z":"C","t":"2026-05-02T14:00:00.123456789Z"}"#;

/// A stock trade, whose `p` is a price: the market is in `sym`.
const MASSIVE_TRADE: &str = r#"{"ev":"T","sym":"AAPL","p":150.25,"s":100,"t":1704067200000,"c":[2],"i":"12345","x":4,"z":3,"q":987654}"#;

const LSE_TICK: &str = r#"{"type":"tick","symbol":"BTC/USD","ts":"2026-01-02T09:37:24.760146+00:00","price":42000.5,"bid":42000.5,"ask":42001.0,"volume":0.00155}"#;

fn benchmark_shared_routing() {
    let mut c = Criterion::default().configure_from_args();

    for trades in [1, 10, 100] {
        let frame = array_of(ALPACA_TRADE, trades);
        let mut group = venue_group(&mut c, "alpaca", trades);
        bench_route(
            &mut group,
            trades,
            &frame,
            alpaca::connection::read_unrouted,
        );
        bench_stream::<AlpacaTradeMessage>(&mut group, trades, &frame);
        group.finish();

        let frame = array_of(MASSIVE_TRADE, trades);
        let mut group = venue_group(&mut c, "massive", trades);
        bench_route(
            &mut group,
            trades,
            &frame,
            massive::connection::read_unrouted,
        );
        bench_stream::<MassiveMessages<MassiveTrade>>(&mut group, trades, &frame);
        group.finish();
    }

    let mut group = venue_group(&mut c, "lse", 1);
    bench_route(&mut group, 1, LSE_TICK, lse::connection::read_unrouted);
    bench_stream::<LseMessage>(&mut group, 1, LSE_TICK);
    group.finish();
}

/// A JSON array of `count` copies of `element`.
fn array_of(element: &str, count: usize) -> String {
    format!("[{}]", vec![element; count].join(","))
}

fn venue_group<'a>(
    c: &'a mut Criterion,
    venue: &str,
    trades: usize,
) -> BenchmarkGroup<'a, WallTime> {
    let mut group = c.benchmark_group(venue);
    group.throughput(Throughput::Elements(trades as u64));
    group
}

/// Times the shared connection's read of `frame`, after checking once that it routes.
fn bench_route(
    group: &mut BenchmarkGroup<'_, WallTime>,
    trades: usize,
    frame: &str,
    read: fn(&WsMessage),
) {
    let message = WsMessage::text(frame.to_owned());
    check_routed(read, &message, trades);
    group.bench_function(format!("route/{trades}"), |b| {
        b.iter(|| read(black_box(&message)))
    });
}

/// Times decoding `frame` into `T`, after checking once that it decodes.
fn bench_stream<T: DeserializeOwned>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    trades: usize,
    frame: &str,
) {
    serde_json::from_str::<T>(frame)
        .unwrap_or_else(|error| panic!("the fixture does not decode: {error}"));
    group.bench_function(format!("stream/{trades}"), |b| {
        b.iter(|| serde_json::from_str::<T>(black_box(frame)).unwrap())
    });
}

/// Checks that `read` takes the routing path for every one of the frame's `trades` elements.
///
/// The read returns nothing, so its log is the evidence. With no stream attached, each element
/// that is read and routed is logged as one no stream holds. A frame or element that cannot be
/// read is logged as a warning instead, and the bench would then time that refusal.
fn check_routed(read: fn(&WsMessage), message: &WsMessage, trades: usize) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(Recorder(Arc::clone(&events)));
    tracing::subscriber::with_default(subscriber, || read(message));

    let events = events.lock().unwrap();
    let refused = events.iter().any(|(level, _)| *level <= Level::WARN);
    let unheld = events
        .iter()
        .filter(|(_, text)| text.contains("no stream holds"))
        .count();
    assert!(
        !refused && unheld == trades,
        "the fixture does not route: expected {trades} unheld elements and no warning, logged \
         {events:?}"
    );
}

/// Records each event's level and message.
struct Recorder(Arc<Mutex<Vec<(Level, String)>>>);

impl<S: Subscriber> Layer<S> for Recorder {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut message = Message::default();
        event.record(&mut message);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), message.0));
    }
}

/// An event's `message` field.
#[derive(Default)]
struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}
