//! Comparison with klauspost/reedsolomon on arbitrary input.
//!
//! Shared by the proptests and the fuzz target.

use go_leopard::Error as GoError;
use leopard_codec::{Gf16, Leopard, LeopardError};

#[derive(Debug)]
pub struct Input {
    pub total_shards: usize,
    pub data_shards: usize,
    pub shard_size: usize,
    /// Index and size of a shard with the size different than of the others.
    pub odd_shard: Option<(usize, usize)>,
    /// Indexes of the shards to remove before reconstructing.
    pub missing: Vec<usize>,
    /// Use the 16-bit field with any amount of shards.
    pub gf16: bool,
    pub seed: u64,
}

/// Encodes and reconstructs with both implementations, expecting the same shards
/// and the equivalent errors from them. Errors are expected, panics are bugs.
pub fn check(input: &Input) {
    let Input {
        total_shards,
        data_shards,
        gf16,
        ..
    } = *input;

    let mut shards = random_shards(total_shards, input.shard_size, input.seed);
    if let Some((idx, size)) = input.odd_shard.filter(|_| total_shards > 0) {
        shards[idx % total_shards] = vec![0; size];
    }
    let mut go_shards = shards.clone();

    type Codec<E> = fn(&mut [Vec<u8>], usize) -> Result<(), E>;
    let (encode, reconstruct, go_encode, go_reconstruct): (
        Codec<LeopardError>,
        Codec<LeopardError>,
        Codec<GoError>,
        Codec<GoError>,
    ) = if gf16 {
        (
            encode_gf16,
            reconstruct_gf16,
            go_leopard::encode_gf16,
            go_leopard::reconstruct_gf16,
        )
    } else {
        (
            leopard_codec::encode,
            leopard_codec::reconstruct,
            go_leopard::encode,
            go_leopard::reconstruct,
        )
    };

    let res = encode(&mut shards, data_shards);
    let go_res = go_encode(&mut go_shards, data_shards);
    compare(input, "encode", res, go_res);
    assert!(shards == go_shards, "encoded shards differ: {input:?}");

    for &idx in input.missing.iter().filter(|&&idx| idx < total_shards) {
        shards[idx] = vec![];
    }
    let mut go_shards = shards.clone();

    let res = reconstruct(&mut shards, data_shards);
    let go_res = go_reconstruct(&mut go_shards, data_shards);
    compare(input, "reconstruct", res, go_res);
    assert!(
        shards == go_shards,
        "reconstructed shards differ: {input:?}"
    );
}

fn compare(
    input: &Input,
    operation: &str,
    res: Result<(), LeopardError>,
    go_res: Result<(), GoError>,
) {
    // Go doesn't use leopard if there is no parity and the other codec can handle it
    if input.data_shards == input.total_shards && (1..=256).contains(&input.total_shards) {
        assert!(res.is_err(), "{operation} of {input:?}");
        return;
    }

    let expected = res.as_ref().map(|_| ()).map_err(go_error);
    assert_eq!(go_res, expected, "{operation} of {input:?}: {res:?}");
}

/// The error of Go equivalent to the one of this crate.
fn go_error(error: &LeopardError) -> GoError {
    match error {
        LeopardError::MaxShardNumberExceeded(_) => GoError::MaxShardNum,
        LeopardError::InvalidDataShards(..) => GoError::InvShardNum,
        LeopardError::UnsupportedShardsAmounts(..) => GoError::InvShardCombo,
        LeopardError::EmptyShards => GoError::ShardNoData,
        LeopardError::UnequalShardsLengths => GoError::ShardSize,
        LeopardError::InvalidShardSize(_) => GoError::InvalidShardSize,
        LeopardError::TooFewShards(..) => GoError::TooFewShards,
        LeopardError::ShardNumberMismatch(..) => unreachable!("codec created for the given shards"),
    }
}

// Only the variant of the error is compared, so amounts invalid for `Leopard::new`
// don't need to be reported with the same total.
fn encode_gf16(shards: &mut [Vec<u8>], data_shards: usize) -> Result<(), LeopardError> {
    Leopard::<Gf16>::new(data_shards, shards.len().saturating_sub(data_shards))?.encode(shards)
}

fn reconstruct_gf16(shards: &mut [Vec<u8>], data_shards: usize) -> Result<(), LeopardError> {
    Leopard::<Gf16>::new(data_shards, shards.len().saturating_sub(data_shards))?.reconstruct(shards)
}

fn random_shards(shards: usize, shard_size: usize, seed: u64) -> Vec<Vec<u8>> {
    // xorshift
    let mut state = seed | 1;
    (0..shards)
        .map(|_| {
            (0..shard_size)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (state >> 32) as u8
                })
                .collect()
        })
        .collect()
}
