//! Single-number benchmark for optimisation campaigns: prints the median time of
//! each component and their geometric mean as `geomean_ms: X`.
//!
//! The components use the inputs and code of `eds/512B` and `reconstruct/512B` in
//! `benches/leopard.rs`, see `benches/README.md`.

use std::env;
use std::hint::black_box;
use std::time::{Duration, Instant};

mod common;
use common::{eds_layout, extend, parity, random_shards, without_data, SHARE_SIZE};

/// Runs `setup` untimed and `routine` timed, `warmup` + `iters` times; returns the median.
fn measure<I, O>(
    warmup: usize,
    iters: usize,
    mut setup: impl FnMut() -> I,
    mut routine: impl FnMut(I) -> O,
) -> Duration {
    assert!(iters % 2 == 1, "an odd number of samples has one median");
    let mut times = Vec::with_capacity(iters);
    for i in 0..warmup + iters {
        let input = setup();
        let start = Instant::now();
        let output = routine(black_box(input));
        let elapsed = start.elapsed();
        drop(black_box(output));
        if i >= warmup {
            times.push(elapsed);
        }
    }
    times.sort();
    times[times.len() / 2]
}

fn eds(k: usize, iters: usize) -> Duration {
    // Encoding overwrites the parity shares, so the square is reused across iterations.
    let mut eds = eds_layout(random_shards(k * k, SHARE_SIZE), k);
    measure(1, iters, || (), |()| extend(&mut eds, k))
}

/// All data shards missing, only parity present, as in lumina's `Row::from_raw`.
fn reconstruct(k: usize, iters: usize) -> Duration {
    let parity = parity(&random_shards(k, SHARE_SIZE));
    measure(
        3,
        iters,
        || without_data(&parity),
        |mut shards| {
            leopard_codec::reconstruct(&mut shards, k).unwrap();
            shards
        },
    )
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    // `cargo test --benches` runs bench targets without `--bench`, to check that they work.
    // This one takes about 20 s and has nothing to check, so it only runs under `cargo bench`.
    if !args.iter().any(|arg| arg == "--bench") {
        return;
    }
    // Like criterion, run only if a filter given after `--` is part of this target's name, so
    // that `cargo bench -- encode/512B` doesn't run the campaign as well.
    let mut filters = args.iter().filter(|arg| !arg.starts_with('-')).peekable();
    if filters.peek().is_some() && !filters.any(|filter| "campaign".contains(filter.as_str())) {
        return;
    }

    let components = [
        ("eds_k128_ms", eds(128, 9)),
        ("eds_k256_ms", eds(256, 5)),
        ("eds_k512_ms", eds(512, 3)),
        ("rec_k128_ms", reconstruct(128, 101)),
        ("rec_k512_ms", reconstruct(512, 51)),
    ];

    let mut log_sum = 0.0;
    for (name, time) in &components {
        let ms = time.as_secs_f64() * 1e3;
        log_sum += ms.ln();
        println!("{name}: {ms:.4}");
    }
    let geomean = (log_sum / components.len() as f64).exp();
    println!("geomean_ms: {geomean:.4}");
}
