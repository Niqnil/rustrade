// Example code: panics are acceptable for demonstration.
#![allow(clippy::unwrap_used, clippy::expect_used)]

//! Records a run whose streams go down, as a live or paper run's do, and writes its chart to an
//! HTML file, or an image of it:
//!
//! ```text
//! cargo run -p rustrade-chart --example chart_an_outage -- outage.html
//! cargo run -p rustrade-chart --example chart_an_outage -- outage.svg
//! ```
//!
//! The prices are made up, and so are the outages. The chart shades each one, and says what it was
//! when the pointer is on it:
//! - **The market data goes down for an hour** while a position is held. The engine keeps its last
//!   price, so the PnL is flat. The candles are not, since they are from the venue's history,
//!   fetched afterwards.
//! - **The account stream goes down for 40 minutes.** When it is back, the venue says the position
//!   was closed meanwhile, which the engine never heard of.
//!
//! A real run records all this by itself: see
//! [`SystemBuild::with_recording`](rustrade::system::builder::SystemBuild::with_recording).

mod made_up;

use jiff::SignedDuration;
use rustrade::{
    EngineEvent,
    engine::command::Command,
    execution::AccountStreamEvent,
    recording::{Recorder, RecordingOptions},
};
use rustrade_chart::{Chart, ImageOptions, View};
use rustrade_data::streams::consumer::MarketStreamEvent;
use rustrade_execution::{
    AccountEvent, AccountEventKind, AccountSnapshot, InstrumentAccountSnapshot,
    position::PositionReport,
};
use rustrade_instrument::{Side, exchange::ExchangeIndex, instrument::InstrumentIndex};
use rustrade_integration::collection::one_or_many::OneOrMany;
use std::ops::Range;

const AAA: InstrumentIndex = InstrumentIndex(0);
/// The bars whose close the engine never saw.
const NO_PRICES: Range<usize> = 100..160;
const NO_ACCOUNT: Range<usize> = 230..270;

fn main() {
    let path = std::env::args().nth(1);
    let path = path.unwrap_or_else(|| "outage.html".to_owned());

    let candles = made_up::candles(360, 11, 100);
    let opening = candles[0].close_time - SignedDuration::from_mins(1);
    let (mut engine, mut stepper) = made_up::engine(&made_up::instruments(&["aaa"]), opening);
    let mut recorder = Recorder::new(RecordingOptions::default(), &engine);
    for (bar, candle) in candles.iter().enumerate() {
        let mut events = Vec::new();
        if bar == NO_PRICES.start {
            let down = MarketStreamEvent::Reconnecting(made_up::EXCHANGE);
            events.push(EngineEvent::Market(down));
        }
        if !NO_PRICES.contains(&bar) {
            events.push(made_up::event(AAA, *candle));
        }
        if bar == NO_ACCOUNT.start {
            let down = AccountStreamEvent::Reconnecting(made_up::EXCHANGE);
            events.push(EngineEvent::Account(down));
        }
        if bar == NO_ACCOUNT.end {
            events.push(account_is_back());
        }
        let audits = stepper
            .step(&mut engine, candle.close_time, events)
            .unwrap();
        recorder.record(&engine, &audits);

        let side = match bar {
            40 | 200 => Some(Side::Buy),
            180 => Some(Side::Sell),
            _ => None,
        };
        if let Some(side) = side {
            let order = made_up::market_order(AAA, side, bar.to_string());
            engine.action(&Command::SendOpenRequests(OneOrMany::One(order)));
        }
        let audits = stepper.settle(&mut engine).unwrap();
        recorder.record(&engine, &audits);
    }
    let recording = recorder.finish();
    for mark in &recording.marks {
        println!("{} {:?}", mark.time, mark.kind);
    }

    let chart = Chart::new(&recording)
        .with_title("A run whose streams went down, made-up prices")
        .with_candles(AAA, candles);
    let content = if path.ends_with(".svg") {
        let options = ImageOptions::default();
        chart.to_svg(View::Instrument(AAA), &options).unwrap()
    } else {
        chart.to_html().unwrap()
    };
    std::fs::write(&path, content).unwrap();
    println!("Wrote {path}");
}

/// What an account stream begins with when it is opened again: here, that nothing is held.
fn account_is_back() -> EngineEvent<rustrade_data::event::DataKind> {
    let flat = InstrumentAccountSnapshot::new(AAA, vec![], false, PositionReport::Flat, None);
    EngineEvent::Account(AccountStreamEvent::Item(AccountEvent {
        exchange: ExchangeIndex::new(0),
        kind: AccountEventKind::Snapshot(AccountSnapshot {
            exchange: ExchangeIndex::new(0),
            balances: vec![],
            instruments: vec![flat],
        }),
    }))
}
