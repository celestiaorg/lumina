//! Micro-benchmarks of the byte kernels the FFT butterflies are built of.

// `criterion_group!` generates an undocumented public function.
#![allow(missing_docs)]

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use leopard_codec::bench_internals as k;
use rand::{rngs::StdRng, RngCore, SeedableRng};

const SIZES: [usize; 2] = [512, 64 * 1024];

// Arbitrary logarithms, not MODULUS (which the butterflies special-case as xor only).
const LOG_M8: u8 = 0x5a;

fn random(size: usize, seed: u64) -> Vec<u8> {
    let mut buf = vec![0; size];
    StdRng::seed_from_u64(seed).fill_bytes(&mut buf);
    buf
}

fn kernels(c: &mut Criterion) {
    let mut group = c.benchmark_group("kernels");
    let m8 = k::gf8_prepare(LOG_M8);

    for size in SIZES {
        group.throughput(Throughput::Bytes(size as u64));
        let input = random(size, 1);
        let mut out = random(size, 2);

        group.bench_function(BenchmarkId::new("gf8_mul", size), |b| {
            b.iter(|| k::gf8_mul(black_box(&mut out), black_box(&input), &m8))
        });
        group.bench_function(BenchmarkId::new("gf8_mul_add", size), |b| {
            b.iter(|| k::gf8_mul_add(black_box(&mut out), black_box(&input), &m8))
        });
        group.bench_function(BenchmarkId::new("slice_xor", size), |b| {
            b.iter(|| k::slice_xor(black_box(&input), black_box(&mut out)))
        });
    }
}

criterion_group!(benches, kernels);
criterion_main!(benches);
