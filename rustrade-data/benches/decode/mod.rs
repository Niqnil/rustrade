#![allow(clippy::unwrap_used, clippy::expect_used)] // Benchmark code: panics acceptable

//! The cost of reading and writing timestamps on the market data path, per wire format.
//!
//! Every message a venue sends carries at least one timestamp, so its decoding runs once per event
//! before anything else. This times each wire format the integrations read, alone and inside a
//! whole trade frame, so a change to the timestamp type or its parsing shows up here first.
//!
//! - `timestamp/<format>`: one timestamp alone, read from a JSON value with the same reader the
//!   integrations use. RFC 3339 strings go through the type's own `Deserialize`, epoch values
//!   through the readers in `rustrade_integration::serde::de`. `str_decimal_epoch_s` times the one
//!   public reader there that no built-in integration uses today.
//! - `timestamp/write_rfc3339`: one timestamp written as JSON, as when events are recorded.
//! - `frame/<venue>`: one whole trade frame, as the venue's stream sends it, decoded into the
//!   integration's message type. The timestamp is a share of this, not all of it.
//!
//! The frames are synthetic, built to each venue's documented shape.

use chrono::{DateTime, Utc};
use criterion::{Criterion, Throughput};
use rustrade_data::exchange::{
    binance::trade::BinanceTrade, gateio::spot::trade::GateioSpotTrade,
    kraken::trade::KrakenTrades, okx::trade::OkxTrades,
};
use serde::{Deserialize, de::DeserializeOwned};
use std::hint::black_box;

criterion::criterion_main!(benchmark_decode);

fn benchmark_decode() {
    let mut c = Criterion::default().configure_from_args();
    bench_timestamp(&mut c);
    bench_frame(&mut c);
}

/// A timestamp read as an integer number of milliseconds (Binance, Bybit).
#[derive(Deserialize)]
struct EpochMs(
    #[serde(deserialize_with = "rustrade_integration::serde::de::de_u64_epoch_ms_as_datetime_utc")]
    #[allow(dead_code)] // Only built by the decode being timed; the value is never read
    DateTime<Utc>,
);

/// A timestamp read as a string holding an integer number of milliseconds (OKX).
#[derive(Deserialize)]
struct StrEpochMs(
    #[serde(
        deserialize_with = "rustrade_integration::serde::de::de_str_u64_epoch_ms_as_datetime_utc"
    )]
    #[allow(dead_code)] // Only built by the decode being timed; the value is never read
    DateTime<Utc>,
);

/// A timestamp read as a string holding a decimal number of milliseconds (Gate.io).
#[derive(Deserialize)]
struct StrDecimalEpochMs(
    #[serde(
        deserialize_with = "rustrade_integration::serde::de::de_str_f64_epoch_ms_as_datetime_utc"
    )]
    #[allow(dead_code)] // Only built by the decode being timed; the value is never read
    DateTime<Utc>,
);

/// A timestamp read as a string holding a decimal number of seconds. A public reader no built-in
/// integration uses today.
#[derive(Deserialize)]
struct StrDecimalEpochS(
    #[serde(
        deserialize_with = "rustrade_integration::serde::de::de_str_decimal_epoch_s_as_datetime_utc"
    )]
    #[allow(dead_code)] // Only built by the decode being timed; the value is never read
    DateTime<Utc>,
);

fn bench_timestamp(c: &mut Criterion) {
    let mut group = c.benchmark_group("timestamp");
    group.throughput(Throughput::Elements(1));

    bench_read::<DateTime<Utc>>(&mut group, "rfc3339_whole", r#""2026-05-04T14:30:00Z""#);
    bench_read::<DateTime<Utc>>(
        &mut group,
        "rfc3339_millis",
        r#""2026-05-04T14:30:00.123Z""#,
    );
    bench_read::<DateTime<Utc>>(
        &mut group,
        "rfc3339_micros",
        r#""2026-05-04T14:30:00.123456Z""#,
    );
    bench_read::<DateTime<Utc>>(
        &mut group,
        "rfc3339_nanos",
        r#""2026-05-04T14:30:00.123456789Z""#,
    );
    bench_read::<EpochMs>(&mut group, "epoch_ms", "1777905000123");
    bench_read::<StrEpochMs>(&mut group, "str_epoch_ms", r#""1777905000123""#);
    bench_read::<StrDecimalEpochMs>(
        &mut group,
        "str_decimal_epoch_ms",
        r#""1777905000123.4567""#,
    );
    bench_read::<StrDecimalEpochS>(&mut group, "str_decimal_epoch_s", r#""1777905000.123456""#);

    let time: DateTime<Utc> = serde_json::from_str(r#""2026-05-04T14:30:00.123456789Z""#).unwrap();
    group.bench_function("write_rfc3339", |b| {
        b.iter(|| serde_json::to_string(black_box(&time)).unwrap())
    });

    group.finish();
}

fn bench_frame(c: &mut Criterion) {
    let mut group = c.benchmark_group("frame");
    group.throughput(Throughput::Elements(1));

    // Integer epoch milliseconds in "T".
    bench_read::<BinanceTrade>(
        &mut group,
        "binance_trade",
        r#"{"e":"trade","E":1777905000125,"s":"BTCUSDT","t":4100000001,"p":"95012.34000000","q":"0.01250000","T":1777905000123,"m":true,"M":true}"#,
    );
    // String epoch milliseconds in "ts".
    bench_read::<OkxTrades>(
        &mut group,
        "okx_trades",
        r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"700000001","px":"95012.3","sz":"0.0125","side":"buy","ts":"1777905000123","count":"1"}]}"#,
    );
    // String decimal epoch milliseconds in "create_time_ms".
    bench_read::<GateioSpotTrade>(
        &mut group,
        "gateio_spot_trade",
        r#"{"time":1777905000,"time_ms":1777905000125,"channel":"spot.trades","event":"update","result":{"id":900000001,"create_time":1777905000,"create_time_ms":"1777905000123.4567","side":"sell","currency_pair":"BTC_USDT","amount":"0.0125","price":"95012.34"}}"#,
    );
    // RFC 3339 with microseconds in "timestamp".
    bench_read::<KrakenTrades>(
        &mut group,
        "kraken_trades",
        r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"buy","price":95012.3,"qty":0.0125,"ord_type":"market","trade_id":80000001,"timestamp":"2026-05-04T14:30:00.123456Z"}]}"#,
    );

    group.finish();
}

/// Times decoding `input` into `T`, after checking once that it decodes.
fn bench_read<T: DeserializeOwned>(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    name: &str,
    input: &str,
) {
    serde_json::from_str::<T>(input)
        .unwrap_or_else(|error| panic!("{name}: the fixture does not decode: {error}"));
    group.bench_function(name, |b| {
        b.iter(|| serde_json::from_str::<T>(black_box(input)).unwrap())
    });
}
