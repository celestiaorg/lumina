//! aarch64 kernels of the 8-bit field with NEON.
//!
//! NEON is part of every aarch64 target with std, and this module is only built when it
//! is enabled at compile time, so the kernels need no runtime detection.
//!
//! The nibble lookups of the avx2 kernels in `x86.rs`, built in registers from the
//! products of the basis elements `prepare` gives. Shards are worked on in 64-byte
//! blocks, read and written as four vectors of 16 bytes.

use core::arch::aarch64::*;

/// 8-bit field: `x[] ^= y[] * m` if `ADD`, else `x[] = y[] * m`, with `basis` the
/// products of the basis elements. False, with nothing written, when built with
/// `--cfg leopard_no_simd` to test the scalar code.
pub(crate) fn gf8_mul<const ADD: bool>(x: &mut [u8], y: &[u8], basis: &[u8; 8]) -> bool {
    if cfg!(leopard_no_simd) {
        return false;
    }
    // SAFETY: the module is only built with neon enabled
    unsafe { gf8_mul_neon::<ADD>(x, y, basis) };
    true
}

/// 8-bit field butterfly in one pass, FFT: `x[] ^= y[] * m; y[] ^= x[]`, IFFT:
/// `y[] ^= x[]; x[] ^= y[] * m`. As [`gf8_mul`] otherwise.
pub(crate) fn gf8_butterfly<const FFT: bool>(x: &mut [u8], y: &mut [u8], basis: &[u8; 8]) -> bool {
    if cfg!(leopard_no_simd) {
        return false;
    }
    // SAFETY: the module is only built with neon enabled
    unsafe { gf8_butterfly_neon::<FFT>(x, y, basis) };
    true
}

#[target_feature(enable = "neon")]
fn gf8_mul_neon<const ADD: bool>(x: &mut [u8], y: &[u8], basis: &[u8; 8]) {
    let t = gf8_tables(basis);
    mul_loop::<ADD>(x, y, |v| v.map(|v| gf8_lookup(v, &t)));
}

#[target_feature(enable = "neon")]
fn gf8_butterfly_neon<const FFT: bool>(x: &mut [u8], y: &mut [u8], basis: &[u8; 8]) {
    let t = gf8_tables(basis);
    butterfly_loop::<FFT>(x, y, |v| v.map(|v| gf8_lookup(v, &t)));
}

/// Stores `product` of each 64-byte block of `y` in the block of `x`, or xors it in if `ADD`.
#[inline]
#[target_feature(enable = "neon")]
fn mul_loop<const ADD: bool>(
    x: &mut [u8],
    y: &[u8],
    product: impl Fn([uint8x16_t; 4]) -> [uint8x16_t; 4],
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
#[target_feature(enable = "neon")]
fn butterfly_loop<const FFT: bool>(
    x: &mut [u8],
    y: &mut [u8],
    product: impl Fn([uint8x16_t; 4]) -> [uint8x16_t; 4],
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
#[target_feature(enable = "neon")]
fn load(block: &[u8; 64]) -> [uint8x16_t; 4] {
    // SAFETY: reads the 64 bytes, which need no alignment
    let uint8x16x4_t(a, b, c, d) = unsafe { vld1q_u8_x4(block.as_ptr()) };
    [a, b, c, d]
}

#[inline]
#[target_feature(enable = "neon")]
fn store(block: &mut [u8; 64], [a, b, c, d]: [uint8x16_t; 4]) {
    // SAFETY: writes the 64 bytes, which need no alignment
    unsafe { vst1q_u8_x4(block.as_mut_ptr(), uint8x16x4_t(a, b, c, d)) };
}

#[inline]
#[target_feature(enable = "neon")]
fn xor(a: [uint8x16_t; 4], b: [uint8x16_t; 4]) -> [uint8x16_t; 4] {
    [0, 1, 2, 3].map(|i| veorq_u8(a[i], b[i]))
}

/// Products of the 16 values of the low and of the high nibble.
#[inline]
#[target_feature(enable = "neon")]
fn gf8_tables(basis: &[u8; 8]) -> [uint8x16_t; 2] {
    // SAFETY: reads the 8 bytes, which need no alignment
    let products = unsafe { vld1_u8(basis.as_ptr()) };
    let products = vcombine_u8(products, products);
    [nibble_table(products, 0, 1), nibble_table(products, 4, 1)]
}

#[inline]
#[target_feature(enable = "neon")]
fn gf8_lookup(v: uint8x16_t, t: &[uint8x16_t; 2]) -> uint8x16_t {
    let lo = vqtbl1q_u8(t[0], vandq_u8(v, vdupq_n_u8(0x0f)));
    let hi = vqtbl1q_u8(t[1], vshrq_n_u8::<4>(v));
    veorq_u8(lo, hi)
}

/// Byte `v < 16` is the xor of the bytes `first + stride * bit` of `products` for the
/// set bits of `v`.
#[inline]
#[target_feature(enable = "neon")]
fn nibble_table(products: uint8x16_t, first: u8, stride: u8) -> uint8x16_t {
    const VALUES: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    // SAFETY: reads the 16 bytes, which need no alignment
    let v = unsafe { vld1q_u8(VALUES.as_ptr()) };
    let mut t = vdupq_n_u8(0);
    for bit in 0..4 {
        let product = vqtbl1q_u8(products, vdupq_n_u8(first + stride * bit));
        let set = vtstq_u8(v, vdupq_n_u8(1 << bit));
        t = veorq_u8(t, vandq_u8(product, set));
    }
    t
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::check_kernels;

    #[test]
    fn kernels_match_mul64() {
        check_kernels(
            [gf8_mul_neon::<false>, gf8_mul_neon::<true>],
            [gf8_butterfly_neon::<false>, gf8_butterfly_neon::<true>],
        );
    }

    /// The scalar code is tested with `--cfg leopard_no_simd`, so it must turn off the SIMD.
    #[test]
    fn simd_follows_cfg() {
        let mut x = [0u8; 64];
        assert_eq!(
            gf8_mul::<false>(&mut x, &[0; 64], &[0; 8]),
            !cfg!(leopard_no_simd)
        );
    }
}
