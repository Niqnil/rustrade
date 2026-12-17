#![allow(clippy::unwrap_used, clippy::expect_used)] // Benchmark code: panics acceptable

//! The cost of building an `IndexedInstruments` and of resolving its instruments, at 100, 1,000
//! and 5,000 instruments.
//!
//! - `by_name/<n>`: one `find_instrument_index` per instrument, the whole collection in turn, as a
//!   caller does when it resolves every contract of a book by name.
//! - `by_index/<n>`: one `find_instrument` per instrument, in index order.
//! - `build_chain/<n>`: `IndexedInstruments::new` over an option chain: `n` contracts on one
//!   underlying, so the collection holds two assets.
//! - `build_equities/<n>`: `IndexedInstruments::new` over `n` equities, each its own base asset,
//!   so the collection holds `n + 1` assets and every instrument resolves its assets among them.
//!
//! Names are OCC-style option symbols behind the venue prefix (`alpaca_broker-spy261218c00580000`),
//! longer than `SmolStr` keeps inline, as real contract names are.

use criterion::{BenchmarkId, Criterion};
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
    targets = bench_lookups, bench_build
);

const SIZES: [usize; 3] = [100, 1_000, 5_000];
const EXCHANGE: ExchangeId = ExchangeId::AlpacaBroker;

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
    (0..n)
        .map(|i| {
            // A stride coprime to `n` scatters the names, so the input is not presorted.
            let k = (i * 7_919) % n;
            let right = if k.is_multiple_of(2) { 'C' } else { 'P' };
            let expiry = 261_218 + (k / 2) / 500;
            let strike = 100_000 + ((k / 2) % 500) * 1_000;
            instrument("spy", format!("SPY{expiry}{right}{strike:08}"))
        })
        .collect()
}

/// `n` equities, each its own base asset.
fn equities(n: usize) -> Vec<Instrument<ExchangeId, Asset>> {
    (0..n)
        .map(|i| {
            let symbol = format!("eq{:05}", (i * 7_919) % n);
            instrument(&symbol, symbol.to_uppercase())
        })
        .collect()
}

fn bench_lookups(c: &mut Criterion) {
    let mut by_name = c.benchmark_group("by_name");
    for n in SIZES {
        let indexed = IndexedInstruments::new(option_chain(n));
        let names = indexed
            .instruments()
            .iter()
            .map(|keyed| keyed.value.name_internal.clone())
            .collect::<Vec<_>>();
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
        by_index.bench_function(BenchmarkId::from_parameter(n), |b| {
            b.iter(|| {
                for index in (0..n).map(InstrumentIndex::new) {
                    black_box(indexed.find_instrument(black_box(index))).unwrap();
                }
            })
        });
    }
    by_index.finish();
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
