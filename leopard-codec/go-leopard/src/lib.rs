//! Rust wrapper over Go's reedsolomon module
//!
//! Native only: the Go library can't be built for wasm32, where this crate is empty.
#![cfg(not(target_arch = "wasm32"))]

use std::ffi::c_uchar;

use thiserror::Error;

#[allow(non_upper_case_globals)]
#[allow(non_camel_case_types)]
#[allow(non_snake_case)]
#[allow(unused)]
mod go {
    include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
}

/// Errors of Go's reedsolomon module
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// `ErrInvShardNum`
    #[error("cannot create Encoder with less than one data shard or less than zero parity shards")]
    InvShardNum,

    /// `ErrMaxShardNum`
    #[error("cannot create Encoder with more than 256 data+parity shards")]
    MaxShardNum,

    /// `ErrInvShardCombo`
    #[error("data and parity shard combination not supported by leopard encoder")]
    InvShardCombo,

    /// `ErrTooFewShards`
    #[error("too few shards given")]
    TooFewShards,

    /// `ErrShardNoData`
    #[error("no shard data")]
    ShardNoData,

    /// `ErrShardSize`
    #[error("shard sizes do not match")]
    ShardSize,

    /// `ErrInvalidShardSize`
    #[error("invalid shard size")]
    InvalidShardSize,

    /// Any other error
    #[error("other error")]
    Other,
}

/// Encode the shards using the Go's reedsolomon module with `WithLeopardGF(true)`
pub fn encode(shards: &mut [Vec<u8>], data_shards: usize) -> Result<(), Error> {
    call(go::encode, shards, data_shards, false)
}

/// Encode the shards using the Go's reedsolomon module with `WithLeopardGF16(true)`
pub fn encode_gf16(shards: &mut [Vec<u8>], data_shards: usize) -> Result<(), Error> {
    call(go::encode, shards, data_shards, true)
}

/// Reconstruct the empty shards using the Go's reedsolomon module with `WithLeopardGF(true)`
pub fn reconstruct(shards: &mut [Vec<u8>], data_shards: usize) -> Result<(), Error> {
    call(go::reconstruct, shards, data_shards, false)
}

/// Reconstruct the empty shards using the Go's reedsolomon module with `WithLeopardGF16(true)`
pub fn reconstruct_gf16(shards: &mut [Vec<u8>], data_shards: usize) -> Result<(), Error> {
    call(go::reconstruct, shards, data_shards, true)
}

type GoFn = unsafe extern "C" fn(*mut *mut c_uchar, *mut u64, u64, u64, u64) -> i64;

fn call(go_fn: GoFn, shards: &mut [Vec<u8>], data_shards: usize, gf16: bool) -> Result<(), Error> {
    // room for Go to put the reconstructed shards in
    let shard_size = shards.iter().map(Vec::len).max().unwrap_or(0);
    for shard in shards.iter_mut() {
        shard.reserve(shard_size - shard.len());
    }

    let mut ptrs: Vec<_> = shards.iter_mut().map(|shard| shard.as_mut_ptr()).collect();
    let mut lens: Vec<_> = shards.iter().map(|shard| shard.len() as u64).collect();

    let res = unsafe {
        go_fn(
            ptrs.as_mut_ptr(),
            lens.as_mut_ptr(),
            data_shards as u64,
            shards.len() as u64,
            gf16 as u64,
        )
    };

    match res {
        0 => {
            for (shard, len) in shards.iter_mut().zip(lens) {
                // SAFETY: Go initialized that many bytes, and they fit, as it only
                // writes the missing shards, at the size reserved above
                unsafe { shard.set_len(len as usize) };
            }
            Ok(())
        }
        1 => Err(Error::InvShardNum),
        2 => Err(Error::MaxShardNum),
        3 => Err(Error::InvShardCombo),
        4 => Err(Error::TooFewShards),
        5 => Err(Error::ShardNoData),
        6 => Err(Error::ShardSize),
        7 => Err(Error::InvalidShardSize),
        _ => Err(Error::Other),
    }
}
