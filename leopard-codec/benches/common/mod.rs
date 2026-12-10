//! Inputs and lumina's call patterns, shared by the `leopard` and `campaign` benches so that
//! both measure the same work. A subdirectory, so cargo doesn't take it for a bench target.

use std::iter;

use rand::{rngs::StdRng, RngCore, SeedableRng};

/// Celestia share size.
pub const SHARE_SIZE: usize = 512;

pub fn random_shards(count: usize, size: usize) -> Vec<Vec<u8>> {
    let mut rng = StdRng::seed_from_u64(count as u64 ^ size as u64);
    (0..count)
        .map(|_| {
            let mut shard = vec![0; size];
            rng.fill_bytes(&mut shard);
            shard
        })
        .collect()
}

/// The `k` parity shards of `k` data shards.
pub fn parity(data: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let k = data.len();
    let mut shards = data.to_vec();
    shards.resize(2 * k, vec![0; data[0].len()]);
    leopard_codec::encode(&mut shards, k).unwrap();
    shards.split_off(k)
}

/// A row with all data shards missing, only parity present, as in lumina's `Row::from_raw`.
pub fn without_data(parity: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut shards = vec![Vec::new(); parity.len()];
    shards.extend(parity.iter().cloned());
    shards
}

/// The `2k x 2k` layout of lumina's `ExtendedDataSquare::from_ods`, with zeroed parity shares.
pub fn eds_layout(ods: Vec<Vec<u8>>, k: usize) -> Vec<Vec<u8>> {
    let width = 2 * k;
    let mut eds = Vec::with_capacity(width * width);
    let mut ods = ods.into_iter();
    for _ in 0..k {
        eds.extend(ods.by_ref().take(k));
        eds.extend(iter::repeat_with(|| vec![0; SHARE_SIZE]).take(k));
    }
    eds.resize(width * width, vec![0; SHARE_SIZE]);
    eds
}

/// The encoding of lumina's `ExtendedDataSquare::from_ods`: rows of the original data, then
/// all columns, then rows of the bottom half.
pub fn extend(eds: &mut [Vec<u8>], k: usize) {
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
