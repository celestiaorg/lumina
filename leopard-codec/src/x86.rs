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

    use rand::{rngs::StdRng, Rng, SeedableRng};

    use super::*;
    use crate::tests::xor;
    use crate::{mul64, prepare, Mul};

    type MulKernel = unsafe fn(&mut [u8], &[u8], &Mul);
    type ButterflyKernel = unsafe fn(&mut [u8], &mut [u8], &Mul);

    /// Each kernel against `mul64`, `mul` as `[=, ^=]` and `butterfly` as `[ifft, fft]`,
    /// for every multiplier. Only for kernels the CPU has.
    fn check_kernels(mul: [MulKernel; 2], butterfly: [ButterflyKernel; 2]) {
        let mut rng = StdRng::seed_from_u64(5);
        let (mut x, mut y) = (vec![0u8; 64 * 5], vec![0u8; 64 * 5]);
        let product = |y: &[u8], m: &Mul| -> Vec<u8> {
            (y.as_chunks().0).iter().flat_map(|y| mul64(y, m)).collect()
        };

        for log_m in 0..=u8::MAX {
            rng.fill(&mut x[..]);
            rng.fill(&mut y[..]);
            let m = prepare(log_m);
            let p = product(&y, &m);

            let mut out = x.clone();
            // SAFETY: the caller checked the features
            unsafe { mul[0](&mut out, &y, &m) };
            assert_eq!(out, p, "mul, log_m={log_m}");

            let mut out = x.clone();
            // SAFETY: the caller checked the features
            unsafe { mul[1](&mut out, &y, &m) };
            assert_eq!(out, xor(&x, &p), "mul_add, log_m={log_m}");

            let (mut fx, mut fy) = (x.clone(), y.clone());
            // SAFETY: the caller checked the features
            unsafe { butterfly[1](&mut fx, &mut fy, &m) };
            let ex = xor(&x, &p);
            assert!(fx == ex && fy == xor(&y, &ex), "fft, log_m={log_m}");

            let (mut fx, mut fy) = (x.clone(), y.clone());
            // SAFETY: the caller checked the features
            unsafe { butterfly[0](&mut fx, &mut fy, &m) };
            let ey = xor(&x, &y);
            assert!(
                fx == xor(&x, &product(&ey, &m)) && fy == ey,
                "ifft, log_m={log_m}"
            );
        }
    }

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
