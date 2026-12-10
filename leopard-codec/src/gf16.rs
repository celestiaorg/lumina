//! The 16-bit field, on top of [`reed_solomon_simd`].
//!
//! It implements the same leopard algorithm over the same field, with SIMD where
//! the CPU supports it. Its high rate encoder gives the same parity as
//! `klauspost/reedsolomon` for every supported amount of shards. The low rate one,
//! which [`reed_solomon_simd::encode`] picks when there is more parity than data,
//! does not, so it must not be used.
//!
//! Encoding (the high rate encoder's steps) and reconstruction are done here with its
//! transforms, on this crate's work buffer, see [`Gf16::encode`] and [`Gf16::reconstruct`].

use std::sync::OnceLock;

use reed_solomon_simd::engine::tables::get_log_walsh;
use reed_solomon_simd::engine::utils::xor_within;
use reed_solomon_simd::engine::{DefaultEngine, Engine, ShardsRefMut};

use crate::{aligned, chunk_size, put_work_mem, take_work_mem, Field};

/// Finite field order: Number of elements in the field
pub(crate) const ORDER: usize = 1 << 16;
/// Modulus for the operations on logarithms
const MODULUS: u16 = u16::MAX;

/// 16-bit field. Each 64 bytes of a shard hold 32 elements, with the low bytes
/// of the elements in the first half and the high bytes in the second half.
#[derive(Debug, Clone, Copy)]
pub struct Gf16;

impl Field for Gf16 {
    const ORDER: usize = ORDER;

    /// The steps of `reed_solomon_simd`'s high rate encoder (`HighRateEncoder::encode`), on
    /// this crate's work buffer: aligned to 64 bytes and kept per thread. The encoder's own
    /// is a `Vec<[u8; 64]>`, allocated per encoder, and where in a cache line its rows start
    /// depends on the allocator.
    fn encode(shards: &mut [&mut [u8]], data_shards: usize, shard_size: usize) {
        let (data, parity) = shards.split_at_mut(data_shards);
        let parity_shards = parity.len();
        let engine = DefaultEngine::new();

        // the transform size, and the work rows: the data padded to a multiple of it
        let m = parity_shards.next_power_of_two();
        let rows = data_shards.next_multiple_of(m);
        let chunk = chunk_size(shard_size, rows, GF16_CHUNK_BUDGET);
        let mut work_mem = take_work_mem(rows * chunk);
        let (work_buf, _) = aligned(&mut work_mem, rows * chunk).as_chunks_mut::<64>();

        // columns are independent, so each chunk of columns is encoded on its own, with a
        // working set that stays in cache. Shards of one chunk are passed whole: with their
        // columns sliced, the same copies made eds at k=256 and k=512 2.5% slower.
        if chunk == shard_size {
            encode_columns(&engine, data, parity, m, work_buf);
        } else {
            let mut data_cols: Vec<&[u8]> = Vec::with_capacity(data_shards);
            let mut off = 0;
            while off < shard_size {
                let end = (off + chunk).min(shard_size);
                data_cols.clear();
                data_cols.extend(data.iter().map(|shard| &shard[off..end]));
                let mut parity_cols: Vec<&mut [u8]> = parity
                    .iter_mut()
                    .map(|shard| &mut shard[off..end])
                    .collect();
                encode_columns(&engine, &data_cols, &mut parity_cols, m, work_buf);
                off = end;
            }
        }

        put_work_mem(work_mem);
    }

    fn reconstruct(shards: &mut [&mut Vec<u8>], data_shards: usize, shard_size: usize) {
        let parity_shards = shards.len() - data_shards;
        let engine = DefaultEngine::new();

        // The decoder of reed_solomon_simd restores only the data shards, and doing it
        // here restores the parity the same way klauspost/reedsolomon does, also if
        // the present shards are not a valid encoding.
        //
        // work layout: [parity (power of two = m)] [data] [zero padding up to n]
        let m = parity_shards.next_power_of_two();
        let data_end = m + data_shards;
        let n = data_end.next_power_of_two();
        let position = |shard: usize| match shard.checked_sub(data_shards) {
            Some(parity) => parity,
            None => m + shard,
        };

        let erased: Vec<bool> = shards.iter().map(|shard| shard.is_empty()).collect();
        let mut err_locs = vec![0; n];
        for (i, shard) in shards.iter().enumerate() {
            if shard.is_empty() {
                err_locs[position(i)] = 1;
            }
        }
        err_locs[parity_shards..m].fill(1);
        eval_error_locator(&mut err_locs);

        // columns are independent, so each chunk of columns is restored on its own, with a
        // working set that stays in cache
        let chunk = chunk_size(shard_size, n, GF16_CHUNK_BUDGET);
        let mut work_mem = take_work_mem(n * chunk);
        let (work_buf, _) = aligned(&mut work_mem, n * chunk).as_chunks_mut::<64>();
        for shard in shards.iter_mut().filter(|shard| shard.is_empty()) {
            shard.reserve_exact(shard_size);
        }

        let mut off = 0;
        while off < shard_size {
            let end = (off + chunk).min(shard_size);
            let chunks = (end - off) / 64;
            let mut work = ShardsRefMut::new(n, chunks, work_buf);
            // the work buffer is reused and not zeroed: the erased and the padding rows
            // are zeroed here
            for (i, shard) in shards.iter().enumerate() {
                let pos = position(i);
                if erased[i] {
                    work[pos].fill([0; 64]);
                } else {
                    work[pos]
                        .as_flattened_mut()
                        .copy_from_slice(&shard[off..end]);
                    engine.mul(&mut work[pos], err_locs[pos]);
                }
            }
            // padding rows
            work.zero(parity_shards..m);
            work.zero(data_end..n);

            engine.ifft(&mut work, 0, n, data_end, 0);
            formal_derivative(&mut work, n);
            engine.fft(&mut work, 0, n, data_end, 0);

            for (i, shard) in shards.iter_mut().enumerate() {
                if erased[i] {
                    let pos = position(i);
                    engine.mul(&mut work[pos], MODULUS - err_locs[pos]);
                    // the chunks are appended in order
                    shard.extend_from_slice(work[pos].as_flattened());
                }
            }
            off = end;
        }

        put_work_mem(work_mem);
    }
}

/// Working set of the 16-bit field transforms which a chunk of columns is sized to,
/// a part of the L3 cache.
pub(crate) const GF16_CHUNK_BUDGET: usize = 4 << 20;

/// `Gf16::encode` of the rows `data` and `parity`, all as wide, which are whole shards or
/// a chunk of their columns, with `work_buf` for the `data.len().next_multiple_of(m)`
/// work rows.
fn encode_columns(
    engine: &DefaultEngine,
    data: &[impl AsRef<[u8]>],
    parity: &mut [impl AsMut<[u8]>],
    m: usize,
    work_buf: &mut [[u8; 64]],
) {
    let data_shards = data.len();
    let rows = data_shards.next_multiple_of(m);
    let mut work = ShardsRefMut::new(rows, data[0].as_ref().len() / 64, work_buf);
    for (i, shard) in data.iter().enumerate() {
        work[i].as_flattened_mut().copy_from_slice(shard.as_ref());
    }

    // first m data shards
    let first_count = data_shards.min(m);
    work.zero(first_count..m);
    engine.ifft(&mut work, 0, m, first_count, m);

    // xor the transforms of the next sets of m, the last one zero padded
    let mut start = m;
    while start < data_shards {
        let count = (data_shards - start).min(m);
        work.zero(start + count..start + m);
        engine.ifft(&mut work, start, m, count, start + m);
        xor_within(&mut work, 0, start, m);
        start += m;
    }

    engine.fft(&mut work, 0, m, parity.len(), 0);

    for (i, shard) in parity.iter_mut().enumerate() {
        shard.as_mut().copy_from_slice(work[i].as_flattened());
    }
}

/// Evaluates the error locator polynomial at the first `n = erasures.len()` positions,
/// where the erasures are, the same as `Engine::eval_poly` does at all the `ORDER` ones.
///
/// That is `fwht(log_walsh * fwht(erasures))`, with transforms of `ORDER` elements.
/// The erasures are zero from `n` on, so the inner transform repeats with period `n`,
/// and only the first `n` elements of the outer one are needed. Both are then
/// transforms of `n` elements, with `log_walsh` folded to `n` elements in between.
fn eval_error_locator(erasures: &mut [u16]) {
    let n = erasures.len();
    debug_assert!(n.is_power_of_two() && n <= ORDER);

    static FOLDED_LOG_WALSH: [OnceLock<Box<[u16]>>; 17] = [const { OnceLock::new() }; 17];
    let folded = FOLDED_LOG_WALSH[n.trailing_zeros() as usize].get_or_init(|| {
        let log_walsh = get_log_walsh();
        (0..n)
            .map(|i| {
                // at most ORDER elements below 2^16, so the sum fits u32
                let sum: u32 = log_walsh[i..].iter().step_by(n).map(|&x| x as u32).sum();
                (sum % MODULUS as u32) as u16
            })
            .collect()
    });

    fwht(erasures);
    for (e, &factor) in erasures.iter_mut().zip(folded.iter()) {
        let product = *e as u32 * factor as u32;
        *e = add_mod(product as u16, (product >> 16) as u16);
    }
    fwht(erasures);
}

/// Walsh-Hadamard transform modulo `MODULUS`, which can be returned for zero.
fn fwht(data: &mut [u16]) {
    let mut dist = 1;
    while dist < data.len() {
        for group in data.chunks_exact_mut(2 * dist) {
            let (low, high) = group.split_at_mut(dist);
            for (a, b) in low.iter_mut().zip(high) {
                (*a, *b) = (add_mod(*a, *b), sub_mod(*a, *b));
            }
        }
        dist *= 2;
    }
}

// z = x + y (mod MODULUS), can return MODULUS
#[inline]
fn add_mod(a: u16, b: u16) -> u16 {
    let sum = a as u32 + b as u32;
    (sum + (sum >> 16)) as u16
}

// z = x - y (mod MODULUS), can return MODULUS
#[inline]
fn sub_mod(a: u16, b: u16) -> u16 {
    let dif = (a as u32).wrapping_sub(b as u32);
    dif.wrapping_add(dif >> 16) as u16
}

/// `work[i - width..i] ^= work[i..i + width]`, for each `i` with `width` of its lowest set bit.
fn formal_derivative(work: &mut ShardsRefMut, n: usize) {
    for i in 1..n {
        let width = ((i ^ (i - 1)) + 1) >> 1;
        let (mut low, high) = work.split_at_mut(i);
        for j in 0..width {
            let y = high[j].as_flattened();
            let x = low[i - width + j].as_flattened_mut();
            for (x, y) in x.iter_mut().zip(y) {
                *x ^= y;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use reed_solomon_simd::rate::{HighRate, Rate};

    use super::*;
    use crate::is_encode_buf_overflow;

    /// The error locator evaluated on `n` elements is the one of `eval_poly`.
    #[test]
    fn eval_error_locator_matches_eval_poly() {
        let mut state = 1u64;
        let mut random = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for bits in 1..=16 {
            let n = 1 << bits;
            for case in 0..4 {
                let mut expected: Box<[u16; ORDER]> = vec![0; ORDER].try_into().unwrap();
                let mut erased = |i: usize| match case {
                    0 => i == 0,
                    1 => i == n - 1,
                    2 => i.is_multiple_of(2),
                    _ => random() % 3 == 0,
                };
                for i in 0..n {
                    if erased(i) {
                        expected[i] = 1;
                    }
                }
                let mut erasures = expected[..n].to_vec();

                DefaultEngine::eval_poly(&mut expected, n);
                eval_error_locator(&mut erasures);

                for i in 0..n {
                    assert_eq!(
                        erasures[i] % MODULUS,
                        expected[i] % MODULUS,
                        "n {n} case {case} at {i}"
                    );
                }
            }
        }
    }

    /// `check_params` accepts exactly the amounts the high rate codec supports,
    /// so the calls to it can't fail.
    #[test]
    fn rate_high_supports_the_same_amounts() {
        let supports = HighRate::<DefaultEngine>::supports;

        for data_shards in 1..ORDER {
            // both sides of every power of two, where the bound changes
            let parity = (0..16).flat_map(|bits| {
                let pow = 1usize << bits;
                [pow - 1, pow, pow + 1]
            });
            for parity_shards in parity.filter(|&p| p >= 1 && data_shards + p <= ORDER) {
                assert_eq!(
                    supports(data_shards, parity_shards),
                    !is_encode_buf_overflow(data_shards, parity_shards, ORDER),
                    "{data_shards} {parity_shards}"
                );
            }
        }
    }
}
