//! Differential tests against klauspost/reedsolomon.

use proptest::{collection, option, prop_oneof, sample, strategy::Strategy};
use test_strategy::proptest;

use check::{check, Input};

mod check;

// The strategies are biased towards valid input, to not end up with errors only.

fn shard_size() -> impl Strategy<Value = usize> {
    prop_oneof![
        3 => sample::select(vec![64usize, 128]),
        1 => sample::select(vec![0usize, 1, 63]),
    ]
}

fn data_shards(total_shards: usize, max_shards: usize) -> impl Strategy<Value = usize> {
    prop_oneof![
        4 => 1..total_shards.max(2),
        1 => 0..=max_shards,
    ]
}

fn odd_shard(max_shards: usize) -> impl Strategy<Value = Option<(usize, usize)>> {
    option::weighted(
        0.2,
        (0..max_shards, sample::select(vec![0usize, 1, 64, 128])),
    )
}

fn missing(max_shards: usize) -> impl Strategy<Value = Vec<usize>> {
    prop_oneof![
        3 => collection::vec(0..max_shards, 0..8),
        1 => collection::vec(0..max_shards, 0..max_shards / 2),
    ]
}

#[proptest]
fn same_as_go_on_arbitrary_input(
    #[strategy(0usize..=300)] total_shards: usize,
    #[strategy(data_shards(#total_shards, 300))] data_shards: usize,
    #[strategy(shard_size())] shard_size: usize,
    #[strategy(odd_shard(300))] odd_shard: Option<(usize, usize)>,
    #[strategy(missing(300))] missing: Vec<usize>,
    gf16: bool,
    seed: u64,
) {
    check(&Input {
        total_shards,
        data_shards,
        shard_size,
        odd_shard,
        missing,
        gf16,
        seed,
    });
}

#[proptest(cases = 16)]
fn same_as_go_on_arbitrary_large_input(
    #[strategy(0usize..=66000)] total_shards: usize,
    #[strategy(data_shards(#total_shards, 66000))] data_shards: usize,
    #[strategy(shard_size())] shard_size: usize,
    #[strategy(odd_shard(66000))] odd_shard: Option<(usize, usize)>,
    #[strategy(missing(66000))] missing: Vec<usize>,
    seed: u64,
) {
    check(&Input {
        total_shards,
        data_shards,
        shard_size,
        odd_shard,
        missing,
        gf16: true,
        seed,
    });
}
