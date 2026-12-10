//! The shape of Fibre in celestia-app: 4096 data and 12288 parity shards of 32 KiB, in the
//! 16-bit field, with celestia-app's `BenchmarkLeopardGF16Production` and
//! `BenchmarkLeopardGF16Reconstruct` "single" cases. Holds about 1.5 GiB, see
//! `benches/README.md`.

// `criterion_group!` generates an undocumented public function.
#![allow(missing_docs)]

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use leopard_codec::{Gf16, Leopard};
use rand::{rngs::StdRng, seq::SliceRandom, SeedableRng};

// only `random_shards` is used here
#[allow(dead_code)]
mod common;
use common::random_shards;

const DATA: usize = 4096;
const PARITY: usize = 12288;
const SIZE: usize = 32 * 1024;

const LEOPARD: &str = "leopard-codec";
const RS_SIMD: &str = "reed-solomon-simd";

/// The present shards of a reconstruction, `DATA` of them.
#[derive(Clone, Copy)]
enum Pattern {
    /// All data missing, the first `DATA` parity shards present.
    Parity,
    /// `DATA` shards present, chosen at random.
    Random,
}

impl Pattern {
    fn name(self) -> &'static str {
        match self {
            Pattern::Parity => "parity",
            Pattern::Random => "random",
        }
    }

    fn present(self) -> Vec<bool> {
        let mut present = vec![false; DATA + PARITY];
        match self {
            Pattern::Parity => present[DATA..2 * DATA].fill(true),
            Pattern::Random => {
                let mut indices: Vec<usize> = (0..DATA + PARITY).collect();
                indices.shuffle(&mut StdRng::seed_from_u64(100));
                for &i in &indices[..DATA] {
                    present[i] = true;
                }
            }
        }
        present
    }
}

fn bench_fibre(c: &mut Criterion) {
    let leopard = Leopard::<Gf16>::new(DATA, PARITY).unwrap();
    let data = random_shards(DATA, SIZE);
    let mut shards = data.clone();
    shards.resize(DATA + PARITY, vec![0; SIZE]);
    // the reconstruct benchmarks need the parity, also when the encode ones are filtered out
    leopard.encode(&mut shards).unwrap();

    let mut group = c.benchmark_group("fibre/encode");
    group.sample_size(10);
    group.throughput(Throughput::Bytes((DATA * SIZE) as u64));
    group.bench_function(LEOPARD, |b| {
        b.iter(|| leopard.encode(black_box(&mut shards)).unwrap())
    });
    let mut encoder = reed_solomon_simd::ReedSolomonEncoder::new(DATA, PARITY, SIZE).unwrap();
    group.bench_function(RS_SIMD, |b| {
        b.iter(|| {
            for shard in black_box(&data) {
                encoder.add_original_shard(shard).unwrap();
            }
            black_box(encoder.encode().unwrap());
        })
    });
    group.finish();
    drop(encoder);

    for pattern in [Pattern::Parity, Pattern::Random] {
        let present = pattern.present();
        let mut group = c.benchmark_group(format!("fibre/reconstruct/{}", pattern.name()));
        group.sample_size(10);
        group.throughput(Throughput::Bytes((DATA * SIZE) as u64));

        // The missing shards are emptied but keep their memory, as celestia-app's benchmark
        // passes `shard[:0]`, so the timed call doesn't allocate. leopard-codec restores
        // every missing shard, the missing parity too.
        let mut input = shards.clone();
        group.bench_function(LEOPARD, |b| {
            b.iter(|| {
                for (shard, &present) in input.iter_mut().zip(&present) {
                    if !present {
                        shard.clear();
                    }
                }
                leopard.reconstruct(black_box(&mut input)).unwrap();
            })
        });
        drop(input);

        let mut decoder = reed_solomon_simd::ReedSolomonDecoder::new(DATA, PARITY, SIZE).unwrap();
        group.bench_function(RS_SIMD, |b| {
            b.iter(|| {
                for (i, shard) in black_box(&shards).iter().enumerate() {
                    if present[i] {
                        match i.checked_sub(DATA) {
                            None => decoder.add_original_shard(i, shard).unwrap(),
                            Some(i) => decoder.add_recovery_shard(i, shard).unwrap(),
                        }
                    }
                }
                black_box(decoder.decode().unwrap());
            })
        });
    }
}

criterion_group!(fibre, bench_fibre);
criterion_main!(fibre);
