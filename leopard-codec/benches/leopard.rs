//! API-level benchmarks shaped after lumina's use of the codec: k data and k parity
//! shards of 512 bytes, see `benches/README.md`.

// `criterion_group!` generates an undocumented public function.
#![allow(missing_docs)]

use std::hint::black_box;
use std::iter;

use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput};
use rand::{rngs::StdRng, RngCore, SeedableRng};

struct Shape {
    size: usize,
    label: &'static str,
    /// Original data square widths: up to 128 the 8-bit field is used, above it the 16-bit one.
    ks: &'static [usize],
    sample_size: usize,
}

/// Celestia shares.
const SHARES: Shape = Shape {
    size: 512,
    label: "512B",
    ks: &[16, 64, 128, 256, 512],
    sample_size: 100,
};

/// Large shards, for kernel-bound throughput.
const LARGE_SHARDS: Shape = Shape {
    size: 64 * 1024,
    label: "64KiB",
    ks: &[32, 512],
    sample_size: 10,
};

const LEOPARD: &str = "leopard-codec";
const RS_SIMD: &str = "reed-solomon-simd";

fn random_shards(count: usize, size: usize) -> Vec<Vec<u8>> {
    let mut rng = StdRng::seed_from_u64(count as u64 ^ size as u64);
    (0..count)
        .map(|_| {
            let mut shard = vec![0; size];
            rng.fill_bytes(&mut shard);
            shard
        })
        .collect()
}

fn bench_encode(c: &mut Criterion, shape: &Shape) {
    let mut group = c.benchmark_group(format!("encode/{}", shape.label));
    group.sample_size(shape.sample_size);

    for &k in shape.ks {
        group.throughput(Throughput::Bytes((k * shape.size) as u64));
        let data = random_shards(k, shape.size);

        let mut shards = data.clone();
        shards.resize(2 * k, vec![0; shape.size]);
        group.bench_function(BenchmarkId::new(LEOPARD, format!("k={k}")), |b| {
            b.iter(|| leopard_codec::encode(black_box(&mut shards), k).unwrap())
        });

        let mut encoder = reed_solomon_simd::ReedSolomonEncoder::new(k, k, shape.size).unwrap();
        group.bench_function(BenchmarkId::new(RS_SIMD, format!("k={k}")), |b| {
            b.iter(|| {
                for shard in black_box(&data) {
                    encoder.add_original_shard(shard).unwrap();
                }
                black_box(encoder.encode().unwrap());
            })
        });
    }
}

/// All data shards missing, only parity present, as in lumina's `Row::from_raw`.
fn bench_reconstruct(c: &mut Criterion, shape: &Shape) {
    let mut group = c.benchmark_group(format!("reconstruct/{}", shape.label));
    group.sample_size(shape.sample_size);

    for &k in shape.ks {
        group.throughput(Throughput::Bytes((k * shape.size) as u64));
        let data = random_shards(k, shape.size);

        let mut shards = data.clone();
        shards.resize(2 * k, vec![0; shape.size]);
        leopard_codec::encode(&mut shards, k).unwrap();
        let parity = shards.split_off(k);
        group.bench_function(BenchmarkId::new(LEOPARD, format!("k={k}")), |b| {
            b.iter_batched(
                || {
                    let mut shards = vec![Vec::new(); k];
                    shards.extend(parity.iter().cloned());
                    shards
                },
                |mut shards| {
                    leopard_codec::reconstruct(black_box(&mut shards), k).unwrap();
                    shards
                },
                BatchSize::LargeInput,
            )
        });

        let rs_parity = reed_solomon_simd::encode(k, k, &data).unwrap();
        let mut decoder = reed_solomon_simd::ReedSolomonDecoder::new(k, k, shape.size).unwrap();
        group.bench_function(BenchmarkId::new(RS_SIMD, format!("k={k}")), |b| {
            b.iter(|| {
                for (i, shard) in black_box(&rs_parity).iter().enumerate() {
                    decoder.add_recovery_shard(i, shard).unwrap();
                }
                black_box(decoder.decode().unwrap());
            })
        });
    }
}

/// A single data shard missing: the per-call cost which doesn't depend on the erasures.
fn bench_reconstruct_one(c: &mut Criterion) {
    let mut group = c.benchmark_group(format!("reconstruct_one/{}", SHARES.label));

    for k in [128, 512] {
        group.throughput(Throughput::Bytes((k * SHARES.size) as u64));
        let mut shards = random_shards(k, SHARES.size);
        shards.resize(2 * k, vec![0; SHARES.size]);
        leopard_codec::encode(&mut shards, k).unwrap();
        shards[0] = Vec::new();

        group.bench_function(BenchmarkId::new(LEOPARD, format!("k={k}")), |b| {
            b.iter_batched(
                || shards.clone(),
                |mut shards| {
                    leopard_codec::reconstruct(black_box(&mut shards), k).unwrap();
                    shards
                },
                BatchSize::LargeInput,
            )
        });
    }
}

/// The `2k x 2k` layout of lumina's `ExtendedDataSquare::from_ods`, with zeroed parity shares.
fn eds_layout(ods: Vec<Vec<u8>>, k: usize) -> Vec<Vec<u8>> {
    let width = 2 * k;
    let mut eds = Vec::with_capacity(width * width);
    let mut ods = ods.into_iter();
    for _ in 0..k {
        eds.extend(ods.by_ref().take(k));
        eds.extend(iter::repeat_with(|| vec![0; SHARES.size]).take(k));
    }
    eds.resize(width * width, vec![0; SHARES.size]);
    eds
}

/// The encoding of lumina's `ExtendedDataSquare::from_ods`: rows of the original data, then
/// all columns, then rows of the bottom half.
fn extend(eds: &mut [Vec<u8>], k: usize) {
    let width = 2 * k;
    for row in eds.chunks_mut(width).take(k) {
        leopard_codec::encode(row, k).unwrap();
    }
    for col in 0..k {
        let mut col: Vec<_> = eds.iter_mut().skip(col).step_by(width).collect();
        leopard_codec::encode(&mut col, k).unwrap();
    }
    for row in eds.chunks_mut(width).skip(k) {
        leopard_codec::encode(row, k).unwrap();
    }
}

fn bench_eds(c: &mut Criterion) {
    let mut group = c.benchmark_group(format!("eds/{}", SHARES.label));
    group.sample_size(10);

    for &k in SHARES.ks {
        group.throughput(Throughput::Bytes((k * k * SHARES.size) as u64));
        // Encoding overwrites the parity shares, so the square is reused across iterations.
        let mut eds = eds_layout(random_shards(k * k, SHARES.size), k);

        group.bench_function(BenchmarkId::new(LEOPARD, format!("k={k}")), |b| {
            b.iter(|| extend(black_box(&mut eds), k))
        });
    }
}

fn benches(c: &mut Criterion) {
    bench_encode(c, &SHARES);
    bench_reconstruct(c, &SHARES);
    bench_reconstruct_one(c);
    bench_eds(c);
    bench_encode(c, &LARGE_SHARDS);
    bench_reconstruct(c, &LARGE_SHARDS);
}

criterion_group!(leopard, benches);
criterion_main!(leopard);
