//! Compares encoding and reconstruction with klauspost/reedsolomon.
#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

use check::{check, Input};

#[path = "../../tests/differential/check.rs"]
mod check;

#[derive(Arbitrary, Debug)]
struct RawInput {
    /// Amounts of shards up to the limit of the 16-bit field are used
    /// only for a single value of it, as they are slow.
    large: u8,
    total_shards: u32,
    data_shards: u32,
    shard_size: u8,
    odd_shard: Option<(u32, u8)>,
    missing: Vec<u32>,
    gf16: bool,
    seed: u64,
}

const SHARD_SIZES: [usize; 6] = [64, 128, 192, 0, 1, 63];

fuzz_target!(|raw: RawInput| {
    // a bit more than the fields can handle
    let max_shards = if raw.large == u8::MAX { 66000 } else { 300 };
    let shards = |x: u32| x as usize % (max_shards + 1);
    let shard_size = |x: u8| SHARD_SIZES[x as usize % SHARD_SIZES.len()];

    check(&Input {
        total_shards: shards(raw.total_shards),
        data_shards: shards(raw.data_shards),
        shard_size: shard_size(raw.shard_size),
        odd_shard: raw
            .odd_shard
            .map(|(idx, size)| (shards(idx), shard_size(size))),
        missing: raw.missing.into_iter().map(shards).collect(),
        gf16: raw.gf16,
        seed: raw.seed,
    });
});
