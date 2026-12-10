//! x86_64 kernels of the 8-bit field, chosen at runtime with feature detection.
//!
//! Multiplying by a constant is linear over GF(2), so a product is the xor of the
//! products of an element's nibbles, looked up with byte shuffles (avx2), or a bit
//! matrix applied to each byte (gfni). Each call builds them in registers from the
//! products of the basis elements that `prepare` gives.
//!
//! Shards are worked on in 64-byte blocks, as in the scalar kernels, read and written
//! as two halves of 32 bytes.

use core::arch::x86_64::*;

/// The kernels the CPU can run.
#[derive(Clone, Copy)]
enum Kernels {
    Avx2,
    /// The 256-bit gfni instructions need avx too, so gfni comes with avx2 here.
    Gfni,
}

/// `None` without avx2, or when built with `--cfg leopard_no_simd` to test the scalar code.
fn kernels() -> Option<Kernels> {
    if cfg!(leopard_no_simd) || !is_x86_feature_detected!("avx2") {
        None
    } else if is_x86_feature_detected!("gfni") {
        Some(Kernels::Gfni)
    } else {
        Some(Kernels::Avx2)
    }
}

/// 8-bit field: `x[] ^= y[] * m` if `ADD`, else `x[] = y[] * m`, with `basis` the
/// products of the basis elements. False, with nothing written, if the CPU has no kernels.
pub(crate) fn gf8_mul<const ADD: bool>(x: &mut [u8], y: &[u8], basis: &[u8; 8]) -> bool {
    match kernels() {
        // SAFETY: the CPU has avx2 and gfni
        Some(Kernels::Gfni) => unsafe { gf8_mul_gfni::<ADD>(x, y, basis) },
        // SAFETY: the CPU has avx2
        Some(Kernels::Avx2) => unsafe { gf8_mul_avx2::<ADD>(x, y, basis) },
        None => return false,
    }
    true
}

/// 8-bit field butterfly in one pass, FFT: `x[] ^= y[] * m; y[] ^= x[]`, IFFT:
/// `y[] ^= x[]; x[] ^= y[] * m`. As [`gf8_mul`] otherwise.
pub(crate) fn gf8_butterfly<const FFT: bool>(x: &mut [u8], y: &mut [u8], basis: &[u8; 8]) -> bool {
    match kernels() {
        // SAFETY: the CPU has avx2 and gfni
        Some(Kernels::Gfni) => unsafe { gf8_butterfly_gfni::<FFT>(x, y, basis) },
        // SAFETY: the CPU has avx2
        Some(Kernels::Avx2) => unsafe { gf8_butterfly_avx2::<FFT>(x, y, basis) },
        None => return false,
    }
    true
}

/// 8-bit field: two FFT (`FFT`) or IFFT layers over the 4 rows `r` in one pass, with the
/// basis products of `[m01, m23, m02]` as in [`gf8_mul`], `None` for a butterfly which
/// only xors. FFT: `m02` on rows (0, 2) and (1, 3), then `m01` on (0, 1) and `m23` on
/// (2, 3); IFFT the other way round. False, with nothing written, if the CPU has no
/// kernels.
pub(crate) fn gf8_dit4<const FFT: bool>(r: [&mut [u8]; 4], m: [Option<&[u8; 8]>; 3]) -> bool {
    let Some(k) = kernels() else { return false };
    // which butterflies multiply, the others only xor
    let mask = m
        .iter()
        .enumerate()
        .fold(0, |a, (i, m)| a | (m.is_some() as u8) << i);
    let m = m.map(|m| m.unwrap_or(&[0; 8]));
    macro_rules! dispatch {
        ($($mask:literal)*) => {
            match (k, mask) {
                $(
                    // SAFETY: the CPU has avx2 and gfni
                    (Kernels::Gfni, $mask) => unsafe { gf8_dit4_gfni::<FFT, $mask>(r, m) },
                    // SAFETY: the CPU has avx2
                    (Kernels::Avx2, $mask) => unsafe { gf8_dit4_avx2::<FFT, $mask>(r, m) },
                )*
                _ => unreachable!(),
            }
        };
    }
    dispatch!(0 1 2 3 4 5 6 7);
    true
}

#[target_feature(enable = "avx2")]
fn gf8_dit4_avx2<const FFT: bool, const MASK: u8>(r: [&mut [u8]; 4], m: [&[u8; 8]; 3]) {
    let t = [gf8_tables(m[0]), gf8_tables(m[1]), gf8_tables(m[2])];
    dit4_loop::<FFT, MASK>(r, |i, v| gf8_shuffle(v, &t[i]));
}

#[target_feature(enable = "avx2,gfni")]
fn gf8_dit4_gfni<const FFT: bool, const MASK: u8>(r: [&mut [u8]; 4], m: [&[u8; 8]; 3]) {
    let a = [
        gf8_bit_matrix(m[0]),
        gf8_bit_matrix(m[1]),
        gf8_bit_matrix(m[2]),
    ];
    dit4_loop::<FFT, MASK>(r, |i, v| _mm256_gf2p8affine_epi64_epi8::<0>(v, a[i]));
}

#[target_feature(enable = "avx2")]
fn gf8_mul_avx2<const ADD: bool>(x: &mut [u8], y: &[u8], basis: &[u8; 8]) {
    let t = gf8_tables(basis);
    mul_loop::<ADD>(x, y, |[u, v]| [gf8_shuffle(u, &t), gf8_shuffle(v, &t)]);
}

#[target_feature(enable = "avx2")]
fn gf8_butterfly_avx2<const FFT: bool>(x: &mut [u8], y: &mut [u8], basis: &[u8; 8]) {
    let t = gf8_tables(basis);
    butterfly_loop::<FFT>(x, y, |[u, v]| [gf8_shuffle(u, &t), gf8_shuffle(v, &t)]);
}

#[target_feature(enable = "avx2,gfni")]
fn gf8_mul_gfni<const ADD: bool>(x: &mut [u8], y: &[u8], basis: &[u8; 8]) {
    let a = gf8_bit_matrix(basis);
    mul_loop::<ADD>(x, y, |[u, v]| {
        [
            _mm256_gf2p8affine_epi64_epi8::<0>(u, a),
            _mm256_gf2p8affine_epi64_epi8::<0>(v, a),
        ]
    });
}

#[target_feature(enable = "avx2,gfni")]
fn gf8_butterfly_gfni<const FFT: bool>(x: &mut [u8], y: &mut [u8], basis: &[u8; 8]) {
    let a = gf8_bit_matrix(basis);
    butterfly_loop::<FFT>(x, y, |[u, v]| {
        [
            _mm256_gf2p8affine_epi64_epi8::<0>(u, a),
            _mm256_gf2p8affine_epi64_epi8::<0>(v, a),
        ]
    });
}

/// Stores `product` of each 64-byte block of `y` in the block of `x`, or xors it in if `ADD`.
#[inline]
#[target_feature(enable = "avx2")]
fn mul_loop<const ADD: bool>(
    x: &mut [u8],
    y: &[u8],
    product: impl Fn([__m256i; 2]) -> [__m256i; 2],
) {
    for (x, y) in x.as_chunks_mut().0.iter_mut().zip(y.as_chunks().0) {
        let mut p = product(load(y));
        if ADD {
            p = xor(p, load(x));
        }
        store(x, p);
    }
}

/// The butterfly on each pair of 64-byte blocks, with `product` the multiplication.
#[inline]
#[target_feature(enable = "avx2")]
fn butterfly_loop<const FFT: bool>(
    x: &mut [u8],
    y: &mut [u8],
    product: impl Fn([__m256i; 2]) -> [__m256i; 2],
) {
    for (x, y) in x.as_chunks_mut().0.iter_mut().zip(y.as_chunks_mut().0) {
        let (mut xv, mut yv) = (load(x), load(y));
        if FFT {
            xv = xor(xv, product(yv));
            yv = xor(yv, xv);
        } else {
            yv = xor(yv, xv);
            xv = xor(xv, product(yv));
        }
        store(x, xv);
        store(y, yv);
    }
}

/// The two layers of 4-way butterflies on each 32-byte block of the 4 rows, loaded once,
/// in registers through both layers, and stored once: 32 rather than 64 bytes, so the
/// blocks, the tables and the temporaries fit the 16 registers. `product(i, v)`
/// multiplies by multiplier `i` of `[m01, m23, m02]`, used only if bit `i` of `MASK` is set,
/// the butterfly only xors otherwise.
#[inline]
#[target_feature(enable = "avx2")]
fn dit4_loop<const FFT: bool, const MASK: u8>(
    r: [&mut [u8]; 4],
    product: impl Fn(usize, __m256i) -> __m256i,
) {
    let [r0, r1, r2, r3] = r;
    let blocks = (r0.as_chunks_mut::<32>().0.iter_mut())
        .zip(r1.as_chunks_mut::<32>().0)
        .zip(r2.as_chunks_mut::<32>().0)
        .zip(r3.as_chunks_mut::<32>().0);
    for (((b0, b1), b2), b3) in blocks {
        // SAFETY: each block is 32 bytes, read and written unaligned
        let ld = |b: &[u8; 32]| unsafe { _mm256_loadu_si256(b.as_ptr().cast()) };
        let mut v = [ld(b0), ld(b1), ld(b2), ld(b3)];
        let mut butterfly = |x: usize, y: usize, m: usize| {
            if MASK & (1 << m) == 0 {
                v[y] = _mm256_xor_si256(v[y], v[x]);
            } else if FFT {
                v[x] = _mm256_xor_si256(v[x], product(m, v[y]));
                v[y] = _mm256_xor_si256(v[y], v[x]);
            } else {
                v[y] = _mm256_xor_si256(v[y], v[x]);
                v[x] = _mm256_xor_si256(v[x], product(m, v[y]));
            }
        };
        if FFT {
            butterfly(0, 2, 2);
            butterfly(1, 3, 2);
            butterfly(0, 1, 0);
            butterfly(2, 3, 1);
        } else {
            butterfly(0, 1, 0);
            butterfly(2, 3, 1);
            butterfly(0, 2, 2);
            butterfly(1, 3, 2);
        }
        for (b, v) in [b0, b1, b2, b3].into_iter().zip(v) {
            // SAFETY: as the loads
            unsafe { _mm256_storeu_si256(b.as_mut_ptr().cast(), v) };
        }
    }
}

#[inline]
#[target_feature(enable = "avx2")]
fn load(block: &[u8; 64]) -> [__m256i; 2] {
    let p = block.as_ptr();
    // SAFETY: both halves are within the 64 bytes, read unaligned
    unsafe {
        [
            _mm256_loadu_si256(p.cast()),
            _mm256_loadu_si256(p.add(32).cast()),
        ]
    }
}

#[inline]
#[target_feature(enable = "avx2")]
fn store(block: &mut [u8; 64], v: [__m256i; 2]) {
    let p = block.as_mut_ptr();
    // SAFETY: both halves are within the 64 bytes, written unaligned
    unsafe {
        _mm256_storeu_si256(p.cast(), v[0]);
        _mm256_storeu_si256(p.add(32).cast(), v[1]);
    }
}

#[inline]
#[target_feature(enable = "avx2")]
fn xor(a: [__m256i; 2], b: [__m256i; 2]) -> [__m256i; 2] {
    [_mm256_xor_si256(a[0], b[0]), _mm256_xor_si256(a[1], b[1])]
}

/// Products of the 16 values of the low and of the high nibble, in both 128-bit lanes.
#[inline]
#[target_feature(enable = "avx2")]
fn gf8_tables(basis: &[u8; 8]) -> [__m256i; 2] {
    let products = _mm256_set1_epi64x(i64::from_le_bytes(*basis));
    [nibble_table(products, 0, 1), nibble_table(products, 4, 1)]
}

#[inline]
#[target_feature(enable = "avx2")]
fn gf8_shuffle(v: __m256i, t: &[__m256i; 2]) -> __m256i {
    let mask = _mm256_set1_epi8(0x0f);
    let lo = _mm256_shuffle_epi8(t[0], _mm256_and_si256(v, mask));
    let hi = _mm256_shuffle_epi8(t[1], _mm256_and_si256(_mm256_srli_epi64::<4>(v), mask));
    _mm256_xor_si256(lo, hi)
}

/// In each 128-bit lane, byte `v < 16` is the xor of the bytes `first + stride * bit`
/// of the lane of `products` for the set bits of `v`.
#[inline]
#[target_feature(enable = "avx2")]
fn nibble_table(products: __m256i, first: i8, stride: i8) -> __m256i {
    #[rustfmt::skip]
    let v = _mm256_setr_epi8(
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    );
    let mut t = _mm256_setzero_si256();
    for bit in 0..4 {
        let product = _mm256_shuffle_epi8(products, _mm256_set1_epi8(first + stride * bit));
        let b = _mm256_set1_epi8(1 << bit);
        let set = _mm256_cmpeq_epi8(_mm256_and_si256(v, b), b);
        t = _mm256_xor_si256(t, _mm256_and_si256(product, set));
    }
    t
}

/// The bit matrix of the multiplication in each 64-bit lane.
#[inline]
#[target_feature(enable = "avx2")]
fn gf8_bit_matrix(basis: &[u8; 8]) -> __m256i {
    bit_matrices(_mm256_set1_epi64x(i64::from_le_bytes(*basis)))
}

/// The bit matrix for `vgf2p8affineqb` in each 64-bit lane, of the linear map with byte
/// `k` of the lane of `images` as the image of the bit `1 << k`: row `i` (byte `7 - i`)
/// has bit `k` set if image `k` has bit `i`.
#[inline]
#[target_feature(enable = "avx2")]
fn bit_matrices(images: __m256i) -> __m256i {
    // transpose the 8x8 bits of each lane, then reverse its bytes
    let x = delta_swap::<7>(images, 0x00aa_00aa_00aa_00aa);
    let x = delta_swap::<14>(x, 0x0000_cccc_0000_cccc);
    let x = delta_swap::<28>(x, 0x0000_0000_f0f0_f0f0);
    #[rustfmt::skip]
    let reverse = _mm256_setr_epi8(
        7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8,
        7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8,
    );
    _mm256_shuffle_epi8(x, reverse)
}

/// Swaps the bits of each 64-bit lane selected by `mask` with the ones `S` bits higher.
#[inline]
#[target_feature(enable = "avx2")]
fn delta_swap<const S: i32>(x: __m256i, mask: i64) -> __m256i {
    let t = _mm256_xor_si256(x, _mm256_srli_epi64::<S>(x));
    let t = _mm256_and_si256(t, _mm256_set1_epi64x(mask));
    _mm256_xor_si256(x, _mm256_xor_si256(t, _mm256_slli_epi64::<S>(t)))
}

#[cfg(test)]
mod tests {
    use std::array;

    use super::*;
    use crate::tests::check_kernels;
    use crate::{mul64, prepare};

    /// Every kernel of the CPU, not only the ones the dispatch picks.
    #[test]
    fn kernels_match_mul64() {
        if is_x86_feature_detected!("avx2") {
            check_kernels(
                [gf8_mul_avx2::<false>, gf8_mul_avx2::<true>],
                [gf8_butterfly_avx2::<false>, gf8_butterfly_avx2::<true>],
            );
        }
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("gfni") {
            check_kernels(
                [gf8_mul_gfni::<false>, gf8_mul_gfni::<true>],
                [gf8_butterfly_gfni::<false>, gf8_butterfly_gfni::<true>],
            );
        }
    }

    /// The scalar code is tested with `--cfg leopard_no_simd`, so it must turn off the SIMD.
    #[test]
    fn simd_follows_cfg() {
        let simd = !cfg!(leopard_no_simd) && is_x86_feature_detected!("avx2");
        assert_eq!(kernels().is_some(), simd);
        let mut x = [0u8; 64];
        assert_eq!(gf8_mul::<false>(&mut x, &[0; 64], &[0; 8]), simd);
    }

    /// `vgf2p8affineqb` on one byte, as the Intel SDM defines it: bit `i` of the result
    /// is the parity of `x` and byte `7 - i` of the matrix `a`.
    fn affine(x: u8, a: u64) -> u8 {
        (0..8).fold(0, |acc, i| {
            let row = (a >> (8 * (7 - i))) as u8;
            acc | ((row & x).count_ones() as u8 & 1) << i
        })
    }

    fn lanes(v: __m256i) -> [u64; 4] {
        // SAFETY: both are 32 bytes of plain data
        unsafe { std::mem::transmute(v) }
    }

    /// The bit matrices applied in software, so that they are tested without gfni.
    #[test]
    fn bit_matrices_match_mul64() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }

        let input: [u8; 64] = array::from_fn(|i| (i * 4 + i / 16) as u8);
        for log_m in 0..=u8::MAX {
            let m = prepare(log_m);
            // SAFETY: the CPU has avx2
            let a = lanes(unsafe { gf8_bit_matrix(&m) });
            assert!(a.iter().all(|&lane| lane == a[0]));
            let product = input.map(|x| affine(x, a[0]));
            assert_eq!(product, mul64(&input, &m), "log_m={log_m}");
        }
    }
}
