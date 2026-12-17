#![allow(clippy::unwrap_used, clippy::expect_used)] // Benchmark code: panics acceptable

//! The cost of building an `IndexedInstruments`, of resolving its instruments, and of the internal
//! name constructors, at 100, 1,000 and 5,000 instruments.
//!
//! - `by_name/<n>`: one `find_instrument_index` per instrument, the whole collection in a
//!   scrambled order, as a caller does when it resolves every contract of a book by name from a
//!   list in no particular order.
//! - `by_index/<n>`: one `find_instrument` per instrument, in a scrambled order.
//!
//!   Each iteration of these two is `n` lookups, so `time:` is the whole pass: read the `thrpt:`
//!   line, or divide by `n`, for the cost of one.
//! - `miss/<n>`: one `find_instrument_index` of a name the collection does not hold, error message
//!   included, as a caller that asks whether a contract is listed pays it.
//! - `build_chain/<n>`: `IndexedInstruments::new` over an option chain: `n` contracts on one
//!   underlying, so the collection holds two assets.
//! - `build_equities/<n>`: `IndexedInstruments::new` over `n` equities, each its own base asset,
//!   so the collection holds `n + 1` assets and every instrument resolves its assets among them.
//! - `name/<case>`: `InstrumentNameInternal::new` of a 32-byte OCC-style name, already lowercase
//!   (`lowercase`) or not (`uppercase`). The timing includes a few nanoseconds of the batch's own
//!   iteration and output write, and the input's drop is a reference-count decrement, not the free
//!   a caller passing a fresh name would pay.
//!
//! The chain's names are OCC-style option symbols behind the venue prefix
//! (`alpaca_broker-spy261218c00580000`), longer than `SmolStr` keeps inline, as real contract names
//! are; the equities' (`alpaca_broker-eq00001`) fit inline, as ticker names do. The index reads only
//! names, exchanges and assets, so every instrument is spot: only the names make the chain a chain.
//! All are on one exchange.

use criterion::{BenchmarkId, Criterion, Throughput};
use rustrade_instrument::{
    Underlying,
    asset::{
        Asset,
        name::{AssetNameExchange, AssetNameInternal},
    },
    exchange::ExchangeId,
    index::IndexedInstruments,
    instrument::{
        Instrument, InstrumentIndex,
        kind::InstrumentKind,
        name::{InstrumentNameExchange, InstrumentNameInternal},
        quote::InstrumentQuoteAsset,
    },
};
use std::hint::black_box;

criterion::criterion_main!(benchmark_index_lookup);

criterion::criterion_group!(
    name = benchmark_index_lookup;
    config = Criterion::default();
    targets = bench_lookups, bench_build, bench_names
);

const SIZES: [usize; 3] = [100, 1_000, 5_000];
const EXCHANGE: ExchangeId = ExchangeId::AlpacaBroker;

/// A stride coprime to every size in [`SIZES`], so `(i * STRIDE) % n` visits each of `0..n` once,
/// out of order.
const STRIDE: usize = 7_919;

fn scrambled(n: usize) -> impl Iterator<Item = usize> {
    (0..n).map(move |i| (i * STRIDE) % n)
}

fn asset(symbol: &str) -> Asset {
    Asset {
        name_internal: AssetNameInternal::from(symbol),
        name_exchange: AssetNameExchange::from(symbol),
    }
}

fn instrument(base: &str, name_exchange: String) -> Instrument<ExchangeId, Asset> {
    let name_exchange = InstrumentNameExchange::from(name_exchange);
    let name_internal = InstrumentNameInternal::new_from_exchange(EXCHANGE, name_exchange.clone());
    Instrument::new(
        EXCHANGE,
        name_internal,
        name_exchange,
        Underlying::new(asset(base), asset("usd")),
        InstrumentQuoteAsset::UnderlyingQuote,
        InstrumentKind::Spot,
        None,
    )
}

/// `n` contracts on SPY: calls and puts over strikes and expiries, in no sorted order.
fn option_chain(n: usize) -> Vec<Instrument<ExchangeId, Asset>> {
    scrambled(n)
        .map(|k| {
            let right = if k.is_multiple_of(2) { 'C' } else { 'P' };
            let expiry = 261_218 + (k / 2) / 500;
            let strike = 100_000 + ((k / 2) % 500) * 1_000;
            instrument("spy", format!("SPY{expiry}{right}{strike:08}"))
        })
        .collect()
}

/// `n` equities, each its own base asset, in no sorted order.
fn equities(n: usize) -> Vec<Instrument<ExchangeId, Asset>> {
    scrambled(n)
        .map(|k| {
            let symbol = format!("eq{k:05}");
            instrument(&symbol, symbol.to_uppercase())
        })
        .collect()
}

fn bench_lookups(c: &mut Criterion) {
    let mut by_name = c.benchmark_group("by_name");
    for n in SIZES {
        let indexed = IndexedInstruments::new(option_chain(n));
        let names = scrambled(n)
            .map(|position| indexed.instruments()[position].value.name_internal.clone())
            .collect::<Vec<_>>();
        by_name.throughput(Throughput::Elements(n as u64));
        by_name.bench_with_input(BenchmarkId::from_parameter(n), &names, |b, names| {
            b.iter(|| {
                for name in names {
                    black_box(indexed.find_instrument_index(EXCHANGE, black_box(name))).unwrap();
                }
            })
        });
    }
    by_name.finish();

    let mut by_index = c.benchmark_group("by_index");
    for n in SIZES {
        let indexed = IndexedInstruments::new(option_chain(n));
        let indices = scrambled(n).map(InstrumentIndex::new).collect::<Vec<_>>();
        by_index.throughput(Throughput::Elements(n as u64));
        by_index.bench_with_input(BenchmarkId::from_parameter(n), &indices, |b, indices| {
            b.iter(|| {
                for index in indices {
                    black_box(indexed.find_instrument(black_box(*index))).unwrap();
                }
            })
        });
    }
    by_index.finish();

    let mut miss = c.benchmark_group("miss");
    let unlisted = InstrumentNameInternal::new("alpaca_broker-spy261218c99999999");
    for n in SIZES {
        let indexed = IndexedInstruments::new(option_chain(n));
        miss.bench_function(BenchmarkId::from_parameter(n), |b| {
            b.iter(|| {
                black_box(indexed.find_instrument_index(EXCHANGE, black_box(&unlisted)))
                    .unwrap_err()
            })
        });
    }
    miss.finish();
}

fn bench_build(c: &mut Criterion) {
    for (group, shape) in [
        (
            "build_chain",
            option_chain as fn(usize) -> Vec<Instrument<ExchangeId, Asset>>,
        ),
        ("build_equities", equities),
    ] {
        let mut group = c.benchmark_group(group);
        for n in SIZES {
            let instruments = shape(n);
            group.bench_with_input(
                BenchmarkId::from_parameter(n),
                &instruments,
                |b, instruments| {
                    b.iter_batched(
                        || instruments.clone(),
                        |instruments| black_box(IndexedInstruments::new(instruments)),
                        criterion::BatchSize::LargeInput,
                    )
                },
            );
        }
        group.finish();
    }
}

fn bench_names(c: &mut Criterion) {
    let mut group = c.benchmark_group("name");
    for (case, name) in [
        ("lowercase", "alpaca_broker-spy261218c00580000"),
        ("uppercase", "alpaca_broker-SPY261218C00580000"),
    ] {
        // Built outside the timing, so the case times the constructor's check and any copy, not
        // building the input.
        let name = smol_str::SmolStr::new(name);
        group.bench_function(case, |b| {
            b.iter_batched(
                || name.clone(),
                |name| black_box(InstrumentNameInternal::new(name)),
                criterion::BatchSize::SmallInput,
            )
        });
    }
    group.finish();
}
