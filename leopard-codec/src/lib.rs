#![doc = include_str!("../README.md")]

use std::cell::Cell;
use std::marker::PhantomData;

use thiserror::Error;

use field::Field;
pub use gf16::Gf16;

/// Number of bits per element of the 8-bit field
pub const BITS: usize = 8;
/// Order of the 8-bit field: Number of elements in the field.
///
/// Up to this many total shards are encoded with the 8-bit field, more than that
/// (up to 65536) with the 16-bit one.
pub const ORDER: usize = u8::MAX as usize + 1;
/// Modulus for the 8-bit field operations
pub const MODULUS: u8 = u8::MAX;
/// LFSR Polynomial that generates the 8-bit field elements
pub const POLYNOMIAL: usize = 0x11D;
/// Basis used for generating the 8-bit field logarithm tables
pub const CANTOR_BASIS: [u8; BITS] = [1, 214, 152, 146, 86, 200, 88, 230];

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod aarch64;
mod gf16;
/// lookup tables
mod lut;
#[cfg(target_arch = "x86_64")]
mod x86;

/// Internal kernels exposed for the benchmarks. Not a stable API.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod bench_internals {
    // The multiplying kernels take slices of the same length, a multiple of 64 bytes, and
    // a multiplier prepared once, as the FFT prepares one per group of butterflies.

    pub type Gf8Mul = super::Mul;

    pub fn gf8_prepare(log_m: u8) -> Gf8Mul {
        super::prepare(log_m)
    }

    pub fn gf8_mul(out: &mut [u8], input: &[u8], m: &Gf8Mul) {
        super::mul(out, input, m)
    }

    pub fn gf8_mul_add(x: &mut [u8], y: &[u8], m: &Gf8Mul) {
        super::mul_add(x, y, m)
    }

    pub fn slice_xor(input: &[u8], output: &mut [u8]) {
        super::slice_xor(input, output)
    }
}

/// Possible errors that can happen when interacting with Leopard.
#[derive(Debug, Error)]
pub enum LeopardError {
    /// Maximum number of shards exceeded.
    #[error("Maximum shard number ({order}) exceeded: {0}", order=gf16::ORDER)]
    MaxShardNumberExceeded(usize),

    /// Data shards amount is zero, or not smaller than the total shards amount.
    #[error("Invalid number of data shards ({0}) for {1} total shards")]
    InvalidDataShards(usize, usize),

    /// This amount of (data, parity) shards is not supported by Leopard algorithm
    /// and would result in out-of-bounds access during encoding or reconstruction.
    /// Please try using different amounts of shards.
    #[error("Unsupported number of data ({0}) and parity ({1}) shards")]
    UnsupportedShardsAmounts(usize, usize),

    /// Some shards contain no data.
    #[error("Shards contain no data")]
    EmptyShards,

    /// Some shards are of different lengths.
    #[error("Shards of different lengths found")]
    UnequalShardsLengths,

    /// Shard size is invalid.
    #[error("Shard size ({0}) should be a multiple of 64")]
    InvalidShardSize(usize),

    /// To few shards to reconstruct data.
    #[error("Too few shards ({0}) to reconstruct data, at least {1} needed")]
    TooFewShards(usize, usize),

    /// The amount of shards differs from the one [`Leopard`] was created for.
    #[error("Got {0} shards, expected {1}")]
    ShardNumberMismatch(usize, usize),
}

/// A result type with [`LeopardError`].
pub type Result<T, E = LeopardError> = std::result::Result<T, E>;

/// Encode parity data into given shards.
///
/// The first `data_shards` shards will be the treated as data shards
/// and the rest as parity shards.
///
/// Up to 256 total shards are encoded with the 8-bit leopard algorithm,
/// more than that with the 16-bit one, the same way as `klauspost/reedsolomon` does
/// with the `WithLeopardGF(true)` option. Use [`Leopard`] to pick the field.
///
/// Every thread which calls it keeps a scratch buffer of up to 1 MiB until it exits.
///
/// # Errors
///
/// If the amounts of data and parity shards are invalid or unsupported,
/// or shards were of incorrect or different lengths.
pub fn encode(shards: &mut [impl AsMut<[u8]>], data_shards: usize) -> Result<()> {
    if shards.len() > ORDER {
        Leopard::<Gf16>::with_total(shards.len(), data_shards)?.encode(shards)
    } else {
        Leopard::<Gf8>::with_total(shards.len(), data_shards)?.encode(shards)
    }
}

/// Leopard codec for a fixed amount of data and parity shards, over the field `F`:
/// [`Gf8`] or [`Gf16`].
///
/// Shards can only be reconstructed with the field they were encoded with, and
/// nothing in them tells which one it was, so the same codec should do both.
/// `Leopard<Gf16>` is compatible with `klauspost/reedsolomon` created with the
/// `WithLeopardGF16(true)` option, and for up to 256 total shards differs from
/// [`encode`] and [`reconstruct`], which use the 8-bit field then.
///
/// ```
/// use leopard_codec::{Gf16, Leopard};
///
/// let codec = Leopard::<Gf16>::new(2, 2)?;
/// let mut shards = vec![vec![1u8; 64], vec![2; 64], vec![0; 64], vec![0; 64]];
/// codec.encode(&mut shards)?;
/// let encoded = shards.clone();
///
/// shards[0].clear();
/// shards[3].clear();
/// codec.reconstruct(&mut shards)?;
/// assert_eq!(shards, encoded);
/// # Ok::<(), leopard_codec::LeopardError>(())
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Leopard<F> {
    data_shards: usize,
    parity_shards: usize,
    field: PhantomData<F>,
}

impl<F: Field> Leopard<F> {
    /// Creates a codec for the given amounts of data and parity shards.
    ///
    /// # Errors
    ///
    /// If the amounts of data and parity shards are invalid or unsupported by the field.
    pub fn new(data_shards: usize, parity_shards: usize) -> Result<Self> {
        Self::with_total(data_shards.saturating_add(parity_shards), data_shards)
    }

    fn with_total(total_shards: usize, data_shards: usize) -> Result<Self> {
        check_params(total_shards, data_shards, F::ORDER)?;
        Ok(Self {
            data_shards,
            parity_shards: total_shards - data_shards,
            field: PhantomData,
        })
    }

    /// Encode parity data into given shards.
    ///
    /// The first `data_shards` shards will be the treated as data shards
    /// and the rest as parity shards.
    ///
    /// Every thread which calls it keeps a scratch buffer of up to 1 MiB until it exits.
    ///
    /// # Errors
    ///
    /// If the amount of shards differs from the one of the codec,
    /// or shards were of incorrect or different lengths.
    pub fn encode(&self, shards: &mut [impl AsMut<[u8]>]) -> Result<()> {
        self.check_shard_number(shards.len())?;

        let mut shards: Vec<&mut [u8]> = shards.iter_mut().map(|shard| shard.as_mut()).collect();
        let shard_size = check_shards(&shards, false)?;

        if !shard_size.is_multiple_of(64) {
            return Err(LeopardError::InvalidShardSize(shard_size));
        }

        F::encode(&mut shards, self.data_shards, shard_size);

        Ok(())
    }

    /// Reconstructs original shards from the provided slice, encoded with
    /// the same field.
    ///
    /// Same as [`reconstruct`] otherwise.
    ///
    /// # Errors
    ///
    /// If the amount of shards differs from the one of the codec,
    /// too few shards are present to reconstruct original data,
    /// or shards were of incorrect or different lengths.
    pub fn reconstruct(&self, shards: &mut [impl AsMut<Vec<u8>>]) -> Result<()> {
        self.check_shard_number(shards.len())?;
        let data_shards = self.data_shards;

        let mut shards: Vec<_> = shards.iter_mut().map(|shard| shard.as_mut()).collect();
        let shard_size = check_shards(&shards, true)?;

        let present_shards = shards.iter().filter(|shard| !shard.is_empty()).count();
        if present_shards == 0 {
            return Err(LeopardError::EmptyShards);
        }
        if present_shards == shards.len() {
            // all shards present, nothing to do
            return Ok(());
        }

        // Check if we have enough to reconstruct.
        if present_shards < data_shards {
            return Err(LeopardError::TooFewShards(present_shards, data_shards));
        }

        if !shard_size.is_multiple_of(64) {
            return Err(LeopardError::InvalidShardSize(shard_size));
        }

        F::reconstruct(&mut shards, data_shards, shard_size);

        Ok(())
    }

    fn check_shard_number(&self, shard_number: usize) -> Result<()> {
        let total_shards = self.data_shards + self.parity_shards;
        if shard_number != total_shards {
            return Err(LeopardError::ShardNumberMismatch(
                shard_number,
                total_shards,
            ));
        }
        Ok(())
    }
}

fn encode_inner(shards: &mut [&mut [u8]], data_shards: usize, shard_size: usize) {
    let parity_shards = shards.len() - data_shards;

    let m = ceil_pow2(parity_shards);
    let mtrunc = m.min(data_shards);

    // 'work' is a temporary buffer where the parity shards are computed.
    // the first m rows are where the resulting parity shards will end up,
    // another m rows are needed if the data doesn't fit in m.
    let rows = if m < data_shards { 2 * m } else { m };
    // columns are independent: the shards are encoded a chunk of columns at a time, so
    // that the working set of the transforms stays in cache
    let chunk = chunk_size(shard_size, rows + data_shards, GF8_CHUNK_BUDGET);
    let mut work_mem = take_work_mem(rows * chunk);
    let work_buf = aligned(&mut work_mem, rows * chunk);

    let skew_lut = &lut::FFT_SKEW[m - 1..];
    let last_count = data_shards % m;

    let (data, parity) = shards.split_at_mut(data_shards);
    let mut data_chunk: Vec<&[u8]> = Vec::with_capacity(data_shards);

    let mut off = 0;
    while off < shard_size {
        let end = (off + chunk).min(shard_size);
        let len = end - off;
        data_chunk.clear();
        data_chunk.extend(data.iter().map(|shard| &shard[off..end]));
        let mut work: Vec<_> = work_buf[..rows * len].chunks_exact_mut(len).collect();

        ifft_dit_encoder(
            &data_chunk,
            mtrunc,
            &mut work,
            None, // No xor output
            m,
            skew_lut,
        );

        // goto skip_body
        if m < data_shards {
            let (xor_out, work) = work.split_at_mut(m);
            let mut n = m;

            // for sets of m data pieces
            while n <= data_shards - m {
                // work <- work xor IFFT(data + i, m, m + i)
                ifft_dit_encoder(&data_chunk[n..], m, work, Some(xor_out), m, &skew_lut[n..]);
                n += m;
            }

            // Handle final partial set of m pieces:
            if last_count != 0 {
                ifft_dit_encoder(
                    &data_chunk[n..],
                    last_count,
                    work,
                    Some(xor_out),
                    m,
                    &skew_lut[n..],
                );
            }
        }

        // work <- FFT(work, m, 0)
        fft_dit(&mut work, parity_shards, m, &lut::FFT_SKEW[..], None);

        for (shard, work) in parity.iter_mut().zip(work.iter()) {
            shard[off..end].copy_from_slice(work);
        }
        off = end;
    }

    put_work_mem(work_mem);
}

/// Working set of the 8-bit field transforms which a chunk of columns is sized to,
/// about the L2 cache.
const GF8_CHUNK_BUDGET: usize = 256 << 10;

/// The width of the column chunks for `rows` rows of the working set: about
/// `budget / rows`, a multiple of 64 and at least `MIN_CHUNK`, or the whole shard.
/// Narrower chunks would leave too few columns per call of the kernels.
fn chunk_size(shard_size: usize, rows: usize, budget: usize) -> usize {
    const MIN_CHUNK: usize = 256;
    let chunk = (budget / rows).max(MIN_CHUNK);
    (chunk & !63).min(shard_size)
}

/// Validates shards amounts.
fn check_params(total_shards: usize, data_shards: usize, order: usize) -> Result<()> {
    if data_shards == 0 || data_shards >= total_shards {
        return Err(LeopardError::InvalidDataShards(data_shards, total_shards));
    }
    if total_shards > gf16::ORDER {
        return Err(LeopardError::MaxShardNumberExceeded(total_shards));
    }
    let parity_shards = total_shards - data_shards;
    if is_encode_buf_overflow(data_shards, parity_shards, order) {
        return Err(LeopardError::UnsupportedShardsAmounts(
            data_shards,
            parity_shards,
        ));
    }
    Ok(())
}

/// Leopard requires `ceil_pow2(parity_shards) + data_shards` to not exceed the order
/// of the field: the encoder indexes the fft skew table up to that bound and the decoder
/// works on `ceil_pow2(m + data_shards)` rows, which must fit in the field.
fn is_encode_buf_overflow(data_shards: usize, parity_shards: usize, order: usize) -> bool {
    ceil_pow2(parity_shards) + data_shards > order
}

/// Reconstructs original shards from the provided slice.
///
/// The shards which are missing should be provided as empty `Vec`s.
///
/// Reconstruction can only happen if the amount of present data and parity shards
/// is equal or greater than the `data_shards`.
///
/// The first `data_shards` shards will be the treated as data shards
/// and the rest as parity shards.
///
/// The present shards are trusted. A corrupted shard is not detected
/// and results in wrong data in the reconstructed shards.
///
/// If all the shards are present nothing is done, and the only thing checked
/// about their length is that it is the same for all of them.
///
/// Every thread which calls it keeps a scratch buffer of up to 1 MiB until it exits.
///
/// # Errors
///
/// If the amounts of data and parity shards are invalid or unsupported,
/// too few shards are present to reconstruct original data,
/// or shards were of incorrect or different lengths.
pub fn reconstruct(shards: &mut [impl AsMut<Vec<u8>>], data_shards: usize) -> Result<()> {
    if shards.len() > ORDER {
        Leopard::<Gf16>::with_total(shards.len(), data_shards)?.reconstruct(shards)
    } else {
        Leopard::<Gf8>::with_total(shards.len(), data_shards)?.reconstruct(shards)
    }
}

fn reconstruct_inner(shards: &mut [&mut Vec<u8>], data_shards: usize, shard_size: usize) {
    let parity_shards = shards.len() - data_shards;

    let m = ceil_pow2(parity_shards);
    let n = ceil_pow2(m + data_shards);

    // save the info which shards were empty
    let empty_shards_mask: Vec<_> = shards.iter().map(|shard| shard.is_empty()).collect();
    // and recreate them
    for shard in shards.iter_mut().filter(|shard| shard.is_empty()) {
        shard.resize(shard_size, 0);
    }

    // work rows: [parity, padded to m] [data] [padding to n]
    // the shard of row `i`, `None` for padding
    let shard_of_row = |i: usize| match i.checked_sub(m) {
        None => (i < parity_shards).then_some(data_shards + i),
        Some(i) => (i < data_shards).then_some(i),
    };
    // rows which are zero in work: missing shards and padding
    let zero: Vec<bool> = (0..n)
        .map(|i| shard_of_row(i).is_none_or(|s| empty_shards_mask[s]))
        .collect();
    // rows which are reconstructed: missing shards
    let needed: Vec<bool> = (0..n)
        .map(|i| shard_of_row(i).is_some_and(|s| empty_shards_mask[s]))
        .collect();

    // erasures, the padding up to m counts as erased
    let mut err_locs: Vec<u8> = (0..n)
        .map(|i| (i < m + data_shards && zero[i]) as u8)
        .collect();

    // TODO: No inversion...

    eval_error_locator(&mut err_locs, m + data_shards);

    let chunk = chunk_size(shard_size, n, GF8_CHUNK_BUDGET);
    let mut work_mem = take_work_mem(chunk * n);
    let work_buf = aligned(&mut work_mem, chunk * n);
    // multipliers of the present and the restored rows
    let err_mul: Vec<Option<Mul>> = (0..n)
        .map(|i| match shard_of_row(i) {
            Some(s) if !empty_shards_mask[s] => Some(prepare(err_locs[i])),
            Some(_) if needed[i] => Some(prepare(sub_mod(MODULUS, err_locs[i]))),
            _ => None,
        })
        .collect();

    let mut off = 0;
    while off < shard_size {
        let end = (off + chunk).min(shard_size);
        let len = end - off;
        let mut work: Vec<_> = work_buf[..n * len].chunks_exact_mut(len).collect();

        // work <- present shards times the error locator, other rows zero. The work buffer
        // is reused and not zeroed: every row must be written here, the zero mask of the
        // IFFT and the formal derivative rely on the zero rows.
        for (i, work) in work.iter_mut().enumerate() {
            match shard_of_row(i).filter(|&s| !empty_shards_mask[s]) {
                Some(s) => mul(work, &shards[s][off..end], err_mul[i].as_ref().unwrap()),
                None => work.fill(0),
            }
        }

        // work <- IFFT(work, n, 0)
        ifft_dit_decoder(
            m + data_shards,
            &mut work,
            n,
            &lut::FFT_SKEW[..],
            zero.clone(),
        );

        // work <- FormalDerivative(work, n)
        for i in 1..n {
            let width = ((i ^ (i - 1)) + 1) >> 1;
            let (output, input) = work.split_at_mut(i);
            slices_xor(
                &mut output[i - width..],
                input.iter_mut().map(|elem| &**elem),
            );
        }

        // work <- FFT(work, n, 0) truncated to m + dataShards
        fft_dit(
            &mut work,
            m + data_shards,
            n,
            &lut::FFT_SKEW[..],
            Some(&needed),
        );

        // Reveal erasures
        //
        //  Original = -ErrLocator * FFT( Derivative( IFFT( ErrLocator * ReceivedData ) ) )
        for (i, work) in work.iter().enumerate() {
            if needed[i] {
                let s = shard_of_row(i).unwrap();
                mul(&mut shards[s][off..end], work, err_mul[i].as_ref().unwrap());
            }
        }
        off = end;
    }

    put_work_mem(work_mem);
}

/// Work buffers up to this size are kept for the next calls on the thread.
const MAX_KEPT_WORK_MEM: usize = 1 << 20;

thread_local! {
    static WORK_MEM: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// The rows of the work buffer start at this alignment, so that the vector loads and
/// stores of a 64-byte block don't cross cache lines.
const WORK_ALIGN: usize = 64;

/// Returns a buffer with room for `len` bytes from an address aligned to [`WORK_ALIGN`],
/// see [`aligned`], which isn't zeroed. Give it back with [`put_work_mem`] to spare the
/// next call on the thread the allocation and its page faults.
fn take_work_mem(len: usize) -> Vec<u8> {
    let len = len + WORK_ALIGN - 1;
    if len > MAX_KEPT_WORK_MEM {
        return vec![0; len];
    }
    // `try_with` fails if called from a thread local destructor after `WORK_MEM` was
    // destroyed, a fresh buffer is fine then.
    let work_mem = WORK_MEM.try_with(Cell::take).unwrap_or_default();
    if work_mem.len() < len {
        // a new buffer rather than `resize`, which would over-allocate and copy stale bytes
        return vec![0; len];
    }
    work_mem
}

/// The `len` bytes of a buffer from [`take_work_mem`] which start at an address aligned
/// to [`WORK_ALIGN`].
fn aligned(work_mem: &mut [u8], len: usize) -> &mut [u8] {
    let start = work_mem.as_ptr().align_offset(WORK_ALIGN);
    &mut work_mem[start..start + len]
}

/// Keeps a buffer from [`take_work_mem`] for the next call on the thread, if it is
/// small enough.
fn put_work_mem(work_mem: Vec<u8>) {
    if work_mem.capacity() <= MAX_KEPT_WORK_MEM {
        // nothing to keep it in if `WORK_MEM` was destroyed already
        let _ = WORK_MEM.try_with(|cell| cell.set(work_mem));
    }
}

/// Evaluates the error locator polynomial in place on the `n = err_locs.len()` points
/// of the decoder, from the erasures `err_locs`, which are zero from `mtrunc` on.
///
/// Equivalent to FWHT_N(log_walsh · FWHT_N(e)) truncated to n, for the field order N:
/// e is zero from n on, so FWHT_N(e) has period n and log_walsh can be folded mod n.
fn eval_error_locator(err_locs: &mut [u8], mtrunc: usize) {
    let n = err_locs.len();
    debug_assert!(n.is_power_of_two() && n <= ORDER);

    fwht(err_locs, n, mtrunc);

    let mut folded = vec![0; n];
    for chunk in lut::LOG_WALSH.chunks_exact(n) {
        for (f, &l) in folded.iter_mut().zip(chunk) {
            *f = add_mod(*f, l);
        }
    }
    for (err, f) in err_locs.iter_mut().zip(folded) {
        *err = mul_mod(*err, f);
    }

    fwht(err_locs, n, n);
}

fn shard_size(shards: &[impl AsRef<[u8]>]) -> usize {
    shards
        .iter()
        .map(|shard| shard.as_ref().len())
        .find(|&len| len != 0)
        .unwrap_or(0)
}

// checkShards will check if shards are the same size
// or 0, if allowed. An error is returned if this fails.
// An error is also returned if all shards are size 0.
//
// returns the length of the single shard
fn check_shards(shards: &[impl AsRef<[u8]>], allow_zero: bool) -> Result<usize> {
    let size = shard_size(shards);

    if size == 0 {
        if allow_zero {
            return Ok(0);
        } else {
            return Err(LeopardError::EmptyShards);
        }
    }

    // NOTE: for happy case fold would be faster
    let are_all_same_size = shards.iter().all(|shard| {
        let shard = shard.as_ref();
        if allow_zero && shard.is_empty() {
            true
        } else {
            shard.len() == size
        }
    });

    if !are_all_same_size {
        return Err(LeopardError::UnequalShardsLengths);
    }

    Ok(size)
}

// z = x + y (mod Modulus)
#[inline]
const fn add_mod(a: u8, b: u8) -> u8 {
    let sum = a as u32 + b as u32;

    // Partial reduction step, allowing for kModulus to be returned
    (sum + (sum >> BITS)) as u8
}

// z = x - y (mod Modulus)
#[inline]
const fn sub_mod(a: u8, b: u8) -> u8 {
    let b = if a < b { b as u32 + 1 } else { b as u32 };
    // make sure we don't underflow
    let a = a as u32 + ORDER as u32;
    let dif = a - b;

    dif as u8
}

// Note that this operation is not a normal multiplication in a finite
// field because the right operand is already a logarithm.  This is done
// because it moves K table lookups from the Decode() method into the
// initialization step that is less performance critical.  The LogWalsh[]
// table below contains precalculated logarithms so it is easier to do
// all the other multiplies in that form as well.
#[inline]
fn mul_log(a: u8, log_b: u8) -> u8 {
    if a == 0 {
        0
    } else {
        let log_a = lut::log(a);
        lut::exp(add_mod(log_a, log_b))
    }
}

// `pub` in a private module: a bound of the public API that users can't implement.
mod field {
    /// A finite field of the leopard algorithm, with the codec over it.
    pub trait Field {
        /// Number of elements in the field.
        const ORDER: usize;

        /// Computes the parity shards, which follow the `data_shards` data shards.
        ///
        /// The amounts of shards are supported by the field, and all the shards
        /// are `shard_size` long, a non-zero multiple of 64.
        fn encode(shards: &mut [&mut [u8]], data_shards: usize, shard_size: usize);

        /// Restores the empty shards from enough present ones, which are
        /// `shard_size` long, a non-zero multiple of 64.
        fn reconstruct(shards: &mut [&mut Vec<u8>], data_shards: usize, shard_size: usize);
    }
}

/// 8-bit field, each byte of a shard is an element.
#[derive(Debug, Clone, Copy)]
pub struct Gf8;

impl Field for Gf8 {
    const ORDER: usize = ORDER;

    fn encode(shards: &mut [&mut [u8]], data_shards: usize, shard_size: usize) {
        encode_inner(shards, data_shards, shard_size);
    }

    fn reconstruct(shards: &mut [&mut Vec<u8>], data_shards: usize, shard_size: usize) {
        reconstruct_inner(shards, data_shards, shard_size);
    }
}

// z = x * y (mod Modulus)
#[inline]
fn mul_mod(a: u8, b: u8) -> u8 {
    (a as usize * b as usize % MODULUS as usize) as u8
}

/// A multiplier prepared for multiplying many shards: the products of the basis elements
/// `1 << bit`. Multiplying by a constant is linear over GF(2), so a product is the xor of
/// the products of the set bits.
type Mul = [u8; BITS];

/// Prepares multiplying by exp(log_m).
///
/// `log_m` may be `MODULUS`, from the partial reductions of `add_mod` and `sub_mod`, and
/// then gives the same as 0: multiplying by one. (The ffts treat a skew of `MODULUS` as
/// zero, see `butterfly`.)
#[inline]
fn prepare(log_m: u8) -> Mul {
    lut::MULS[log_m as usize]
}

/// Multiplies the elements of 64 bytes of a shard by m. Without lookups, so that it
/// vectorizes.
#[inline(always)]
fn mul64(input: &[u8; 64], m: &Mul) -> [u8; 64] {
    let mut out = [0u8; 64];
    for (bit, &product) in m.iter().enumerate() {
        for (out, &input) in out.iter_mut().zip(input) {
            *out ^= product & 0u8.wrapping_sub((input >> bit) & 1);
        }
    }
    out
}

/// `x[] ^= y[] * m` if `ADD`, else `x[] = y[] * m`, with SIMD kernels chosen at runtime.
/// False, with nothing written, if the CPU has none.
#[allow(unused_variables)]
fn mul_simd<const ADD: bool>(x: &mut [u8], y: &[u8], m: &Mul) -> bool {
    #[cfg(target_arch = "x86_64")]
    return x86::gf8_mul::<ADD>(x, y, m);
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    return aarch64::gf8_mul::<ADD>(x, y, m);
    #[allow(unreachable_code)]
    false
}

/// Two FFT (`FFT`) or IFFT layers over 4 rows with the multipliers `[m01, m23, m02]` in
/// one pass, as `ifft_dit4` and `fft_dit4`. False, with nothing written, if the CPU has no
/// kernels.
#[allow(unused_variables)]
fn dit4_simd<const FFT: bool>(r: [&mut [u8]; 4], m: [&Option<Mul>; 3]) -> bool {
    #[cfg(target_arch = "x86_64")]
    return x86::gf8_dit4::<FFT>(r, m.map(Option::as_ref));
    #[allow(unreachable_code)]
    false
}

/// `fft2` if `FFT`, else `ifft2`, as `mul_simd`.
#[allow(unused_variables)]
fn butterfly_simd<const FFT: bool>(x: &mut [u8], y: &mut [u8], m: &Mul) -> bool {
    #[cfg(target_arch = "x86_64")]
    return x86::gf8_butterfly::<FFT>(x, y, m);
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    return aarch64::gf8_butterfly::<FFT>(x, y, m);
    #[allow(unreachable_code)]
    false
}

// The kernels below take slices of the same length, a multiple of 64 bytes. They
// run the SIMD kernels if the CPU has them, otherwise work one 64-byte block at a
// time, so that each pass over a block vectorizes.

/// x[] ^= y[] * m
#[cfg(any(test, feature = "bench-internals"))]
fn mul_add(x: &mut [u8], y: &[u8], m: &Mul) {
    debug_assert!(x.len() == y.len() && x.len().is_multiple_of(64));
    if mul_simd::<true>(x, y, m) {
        return;
    }
    for (x, y) in x.as_chunks_mut::<64>().0.iter_mut().zip(y.as_chunks().0) {
        let product = mul64(y, m);
        for (x, p) in x.iter_mut().zip(product) {
            *x ^= p;
        }
    }
}

/// out[] = input[] * m
fn mul(out: &mut [u8], input: &[u8], m: &Mul) {
    debug_assert!(out.len() == input.len() && out.len().is_multiple_of(64));
    if mul_simd::<false>(out, input, m) {
        return;
    }
    for (out, input) in out.as_chunks_mut().0.iter_mut().zip(input.as_chunks().0) {
        *out = mul64(input, m);
    }
}

/// FFT butterfly: x[] ^= y[] * m, then y[] ^= x[]
fn fft2(x: &mut [u8], y: &mut [u8], m: &Mul) {
    debug_assert!(x.len() == y.len() && x.len().is_multiple_of(64));
    if butterfly_simd::<true>(x, y, m) {
        return;
    }
    for (x, y) in x
        .as_chunks_mut::<64>()
        .0
        .iter_mut()
        .zip(y.as_chunks_mut().0)
    {
        let product = mul64(y, m);
        for ((x, y), p) in x.iter_mut().zip(y).zip(product) {
            *x ^= p;
            *y ^= *x;
        }
    }
}

/// IFFT butterfly: y[] ^= x[], then x[] ^= y[] * m
fn ifft2(x: &mut [u8], y: &mut [u8], m: &Mul) {
    debug_assert!(x.len() == y.len() && x.len().is_multiple_of(64));
    if butterfly_simd::<false>(x, y, m) {
        return;
    }
    for (x, y) in x
        .as_chunks_mut::<64>()
        .0
        .iter_mut()
        .zip(y.as_chunks_mut().0)
    {
        // not `slice_xor`: a call per 64 bytes made the codec about 35% slower
        for (x, y) in x.iter().zip(y.iter_mut()) {
            *y ^= x;
        }
        let product = mul64(y, m);
        for (x, p) in x.iter_mut().zip(product) {
            *x ^= p;
        }
    }
}

/// The multiplier of a butterfly, `None` if it is exp(MODULUS), which means only xor.
fn butterfly(log_m: u8) -> Option<Mul> {
    (log_m != MODULUS).then(|| prepare(log_m))
}

// Decimation in time (DIT) Fast Walsh-Hadamard Transform of `m` elements
// Unrolls pairs of layers to perform cross-layer operations in registers
// mtrunc: Number of elements that are non-zero at the front of data
fn fwht(data: &mut [u8], m: usize, mtrunc: usize) {
    // Decimation in time: Unroll 2 layers at a time
    let mut dist: usize = 1;
    let mut dist4: usize = 4;

    while dist4 <= m {
        for offset in (0..mtrunc).step_by(dist4) {
            for offset in offset..offset + dist {
                // TODO: maybe in rust not faster
                // TODO: bound checks
                // fwht4(data[i:], dist) inlined...
                // Reading values appear faster than updating pointers.
                // Casting to uint is not faster.
                let t0 = data[offset];
                let t1 = data[offset + dist];
                let t2 = data[offset + dist * 2];
                let t3 = data[offset + dist * 3];

                let (t0, t1) = fwht2alt(t0, t1);
                let (t2, t3) = fwht2alt(t2, t3);
                let (t0, t2) = fwht2alt(t0, t2);
                let (t1, t3) = fwht2alt(t1, t3);

                data[offset] = t0;
                data[offset + dist] = t1;
                data[offset + dist * 2] = t2;
                data[offset + dist * 3] = t3;
            }
        }
        dist = dist4;
        dist4 <<= 2;
    }

    // If there is one layer left:
    if dist < m {
        let (first, second) = data.split_at_mut(dist);
        for (a, b) in first.iter_mut().zip(second) {
            (*a, *b) = fwht2alt(*a, *b);
        }
    }
}

// {a, b} = {a + b, a - b} (Mod Q)
#[inline]
fn fwht2alt(a: u8, b: u8) -> (u8, u8) {
    (add_mod(a, b), sub_mod(a, b))
}

#[inline]
const fn ceil_pow2(x: usize) -> usize {
    let bitwidth = usize::BITS;
    1 << (bitwidth - (x - 1).leading_zeros())
}

// Unrolled IFFT for encoder
fn ifft_dit_encoder(
    data: &[impl AsRef<[u8]>],
    mtrunc: usize,
    work: &mut [&mut [u8]],
    xor_output: Option<&mut [&mut [u8]]>,
    m: usize,
    skew_lut: &[u8],
) {
    // NOTE: may not be valid in rust
    // I tried rolling the memcpy/memset into the first layer of the FFT and
    // found that it only yields a 4% performance improvement, which is not
    // worth the extra complexity.
    for i in 0..mtrunc {
        work[i].copy_from_slice(data[i].as_ref());
    }
    for row in work[mtrunc..m].iter_mut() {
        row.fill(0);
    }

    // Decimation in time: Unroll 2 layers at a time
    let mut dist = 1;
    let mut dist4 = 4;

    while dist4 <= m {
        for r in (0..mtrunc).step_by(dist4) {
            let iend = r + dist;
            let m01 = butterfly(skew_lut[iend]);
            let m02 = butterfly(skew_lut[iend + dist]);
            let m23 = butterfly(skew_lut[iend + dist * 2]);

            // For each set of dist elements:
            // NOTE: this is compatible with klauspost/reedsolomon but diverages from catid/leopard
            for i in r..iend {
                ifft_dit4(&mut work[i..], dist, &m01, &m23, &m02);
            }
        }

        dist = dist4;
        dist4 <<= 2;
        // orig:
        // I tried alternating sweeps left->right and right->left to reduce cache misses.
        // It provides about 1% performance boost when done for both FFT and IFFT, so it
        // does not seem to be worth the extra complexity.
    }

    // If there is one layer left:
    if dist < m {
        // assume that dist = m / 2
        debug_assert_eq!(dist * 2, m);

        let m = butterfly(skew_lut[dist]);

        let (x, y) = work.split_at_mut(dist);
        for i in 0..dist {
            ifft_dit2(x[i], y[i], &m);
        }
    }
    // orig:
    // I tried unrolling this but it does not provide more than 5% performance
    // improvement for 16-bit finite fields, so it's not worth the complexity.

    // NOTE: this is compatible with klauspost/reedsolomon but diverages from catid/leopard
    if let Some(xor_output) = xor_output {
        slices_xor(
            &mut xor_output[..m],
            work[..m].iter_mut().map(|elem| &**elem),
        );
    }
}

// Basic no-frills version for decoder
//
// `zero`: which rows of `work` are known to be zero, butterflies of only zero rows are
// skipped. Used as scratch.
fn ifft_dit_decoder(
    mtrunc: usize,
    work: &mut [&mut [u8]],
    m: usize,
    skew_lut: &[u8],
    mut zero: Vec<bool>,
) {
    // Decimation in time: Unroll 2 layers at a time
    let mut dist = 1;
    let mut dist4 = 4;

    while dist4 <= m {
        // For each set of dist*4 elements:
        for r in (0..mtrunc).step_by(dist4) {
            // butterflies of zeros give zeros
            if zero[r..r + dist4].iter().all(|&zero| zero) {
                continue;
            }
            zero[r..r + dist4].fill(false);

            let iend = r + dist;
            let m01 = butterfly(skew_lut[iend - 1]);
            let m02 = butterfly(skew_lut[iend + dist - 1]);
            let m23 = butterfly(skew_lut[iend + 2 * dist - 1]);

            // For each set of dist elements:
            for i in r..iend {
                ifft_dit4(&mut work[i..], dist, &m01, &m23, &m02);
            }
        }

        dist = dist4;
        dist4 <<= 2;
    }

    // If there is one layer left:
    if dist < m {
        // Assuming that dist = m / 2
        debug_assert_eq!(2 * dist, m);

        // dist is a power of two, so the skew is the MODULUS
        debug_assert!(skew_lut[dist - 1] == MODULUS);

        let (input, output) = work.split_at_mut(dist);
        slices_xor(&mut output[..dist], input.iter_mut().map(|elem| &**elem));
    }
}

fn ifft_dit4(
    work: &mut [&mut [u8]],
    dist: usize,
    m01: &Option<Mul>,
    m23: &Option<Mul>,
    m02: &Option<Mul>,
) {
    let (dist0, dist1) = work.split_at_mut(dist);
    let (dist1, dist2) = dist1.split_at_mut(dist);
    let (dist2, dist3) = dist2.split_at_mut(dist);

    let rows = [
        &mut *dist0[0],
        &mut *dist1[0],
        &mut *dist2[0],
        &mut *dist3[0],
    ];
    if dit4_simd::<false>(rows, [m01, m23, m02]) {
        return;
    }

    // First layer:
    ifft_dit2(dist0[0], dist1[0], m01);
    ifft_dit2(dist2[0], dist3[0], m23);

    // Second layer:
    ifft_dit2(dist0[0], dist2[0], m02);
    ifft_dit2(dist1[0], dist3[0], m02);
}

// 2-way butterfly inverse, only the xor without a multiplier (a skew of MODULUS)
fn ifft_dit2(x: &mut [u8], y: &mut [u8], m: &Option<Mul>) {
    match m {
        Some(m) => ifft2(x, y, m),
        None => slice_xor(&*x, y),
    }
}

// In-place FFT for encoder and decoder
//
// `needed`: if given, which rows of the output are used, others may be left unfinished.
// Butterflies only change their own rows, and later layers only read a subset of them,
// so a group of rows none of which are needed is skipped.
fn fft_dit(
    work: &mut [&mut [u8]],
    mtrunc: usize,
    m: usize,
    skew_lut: &[u8],
    needed: Option<&[bool]>,
) {
    let skip =
        |rows: std::ops::Range<usize>| needed.is_some_and(|needed| !needed[rows].contains(&true));

    // Decimation in time: Unroll 2 layers at a time
    let mut dist4 = m;
    let mut dist = m >> 2;

    while dist != 0 {
        // For each set of dist*4 elements:
        for r in (0..mtrunc).step_by(dist4) {
            if skip(r..r + dist4) {
                continue;
            }

            let iend = r + dist;
            let m01 = butterfly(skew_lut[iend - 1]);
            let m02 = butterfly(skew_lut[iend + dist - 1]);
            let m23 = butterfly(skew_lut[iend + 2 * dist - 1]);

            // For each set of dist elements:
            for i in r..iend {
                fft_dit4(&mut work[i..], dist, &m01, &m23, &m02);
            }
        }

        dist4 = dist;
        dist >>= 2;
    }

    // If there is one layer left:
    if dist4 == 2 {
        for r in (0..mtrunc).step_by(2) {
            if skip(r..r + 2) {
                continue;
            }
            let (x, y) = work.split_at_mut(r + 1);
            fft_dit2(x[r], y[0], &butterfly(skew_lut[r]));
        }
    }
}

// 4-way butterfly
fn fft_dit4(
    work: &mut [&mut [u8]],
    dist: usize,
    m01: &Option<Mul>,
    m23: &Option<Mul>,
    m02: &Option<Mul>,
) {
    let (dist0, dist1) = work.split_at_mut(dist);
    let (dist1, dist2) = dist1.split_at_mut(dist);
    let (dist2, dist3) = dist2.split_at_mut(dist);

    let rows = [
        &mut *dist0[0],
        &mut *dist1[0],
        &mut *dist2[0],
        &mut *dist3[0],
    ];
    if dit4_simd::<true>(rows, [m01, m23, m02]) {
        return;
    }

    // First layer:
    fft_dit2(dist0[0], dist2[0], m02);
    fft_dit2(dist1[0], dist3[0], m02);

    // Second layer:
    fft_dit2(dist0[0], dist1[0], m01);
    fft_dit2(dist2[0], dist3[0], m23);
}

// 2-way butterfly forward, only the xor without a multiplier (a skew of MODULUS)
fn fft_dit2(x: &mut [u8], y: &mut [u8], m: &Option<Mul>) {
    match m {
        Some(m) => fft2(x, y, m),
        None => slice_xor(&*x, y),
    }
}

fn slices_xor<'a>(output: &mut [&mut [u8]], input: impl Iterator<Item = &'a [u8]>) {
    output
        .iter_mut()
        .zip(input)
        .for_each(|(out, inp)| slice_xor(inp, out));
}

fn slice_xor(input: &[u8], output: &mut [u8]) {
    for (out, inp) in output.iter_mut().zip(input) {
        *out ^= inp;
    }
}

#[cfg(test)]
mod tests {
    use std::panic::catch_unwind;

    use rand::{rngs::StdRng, seq::index, Fill, Rng, SeedableRng};
    use test_strategy::{proptest, Arbitrary};

    use super::*;

    #[proptest]
    fn go_reedsolomon_encode_compatibility(input: TestCase) {
        check_go_reedsolomon_encode_compatibility(input, false);
    }

    #[proptest]
    fn go_reedsolomon_encode_compatibility_gf16(#[any(Amounts::Gf16)] input: TestCase) {
        check_go_reedsolomon_encode_compatibility(input, false);
    }

    #[proptest]
    fn encode_reconstruct(input: TestCase) {
        check_encode_reconstruct(input, false);
    }

    #[proptest]
    fn encode_reconstruct_gf16(#[any(Amounts::Gf16)] input: TestCase) {
        check_encode_reconstruct(input, false);
    }

    #[proptest]
    fn encode_is_linear(input: TestCase) {
        check_encode_is_linear(input, false);
    }

    #[proptest]
    fn go_reedsolomon_encode_compatibility_forced_gf16(
        #[any(Amounts::ForcedGf16)] input: TestCase,
    ) {
        check_go_reedsolomon_encode_compatibility(input, true);
    }

    #[proptest]
    fn encode_reconstruct_forced_gf16(#[any(Amounts::ForcedGf16)] input: TestCase) {
        check_encode_reconstruct(input, true);
    }

    #[proptest]
    fn encode_is_linear_forced_gf16(#[any(Amounts::ForcedGf16)] input: TestCase) {
        check_encode_is_linear(input, true);
    }

    #[proptest(cases = 8)]
    fn go_reedsolomon_encode_compatibility_large(#[any(Amounts::Large)] input: TestCase) {
        check_go_reedsolomon_encode_compatibility(input, true);
    }

    #[proptest(cases = 8)]
    fn encode_reconstruct_large(#[any(Amounts::Large)] input: TestCase) {
        check_encode_reconstruct(input, true);
    }

    #[proptest(cases = 8)]
    fn encode_is_linear_large(#[any(Amounts::Large)] input: TestCase) {
        check_encode_is_linear(input, true);
    }

    fn check_go_reedsolomon_encode_compatibility(input: TestCase, gf16: bool) {
        let TestCase {
            data_shards,
            parity_shards,
            shard_size,
            seed,
        } = input;
        let total_shards = data_shards + parity_shards;
        let mut rng = StdRng::seed_from_u64(seed);
        let test_shards = random_shards(&mut rng, total_shards, shard_size);

        let mut shards = test_shards.clone();
        encode_as(&mut shards, data_shards, gf16).unwrap();

        let mut expected = test_shards;
        go_encode_as(&mut expected, data_shards, gf16);

        if expected != shards {
            panic!("Go and Rust encoding differ for {input:#?}")
        }
    }

    fn check_encode_reconstruct(input: TestCase, gf16: bool) {
        let TestCase {
            data_shards,
            parity_shards,
            shard_size,
            seed,
        } = input;
        let total_shards = data_shards + parity_shards;
        let mut rng = StdRng::seed_from_u64(seed);
        let mut shards = random_shards(&mut rng, total_shards, shard_size);

        encode_as(&mut shards, data_shards, gf16).unwrap();

        let expected = shards.clone();

        let missing_shards = rng.random_range(1..=parity_shards);
        for idx in index::sample(&mut rng, total_shards, missing_shards) {
            shards[idx] = vec![];
        }

        reconstruct_as(&mut shards, data_shards, gf16).unwrap();

        if expected != shards {
            panic!("shares differ after reconstruction");
        }
    }

    fn check_encode_is_linear(input: TestCase, gf16: bool) {
        let TestCase {
            data_shards,
            parity_shards,
            shard_size,
            seed,
        } = input;
        let total_shards = data_shards + parity_shards;
        let mut rng = StdRng::seed_from_u64(seed);
        let mut a = random_shards(&mut rng, total_shards, shard_size);
        let mut b = random_shards(&mut rng, total_shards, shard_size);
        let mut a_xor_b: Vec<_> = a.iter().zip(&b).map(|(a, b)| xor(a, b)).collect();
        let mut zeros = vec![vec![0u8; shard_size]; total_shards];
        for parity in &mut zeros[data_shards..] {
            parity.fill(0xff);
        }

        encode_as(&mut a, data_shards, gf16).unwrap();
        encode_as(&mut b, data_shards, gf16).unwrap();
        encode_as(&mut a_xor_b, data_shards, gf16).unwrap();
        encode_as(&mut zeros, data_shards, gf16).unwrap();

        assert!(zeros.iter().flatten().all(|&x| x == 0));
        for i in data_shards..total_shards {
            assert!(a_xor_b[i] == xor(&a[i], &b[i]), "parity {i} not linear");
        }
    }

    /// Every supported (data, parity) pair, against Go, with deterministic
    /// erasure patterns.
    #[test]
    fn all_supported_amounts() {
        let mut rng = StdRng::seed_from_u64(0);
        for data_shards in 1..ORDER {
            for parity_shards in 1..=ORDER - data_shards {
                if !is_encode_buf_overflow(data_shards, parity_shards, ORDER) {
                    check_amounts(&mut rng, data_shards, parity_shards, 64);
                }
            }
        }
    }

    /// Amounts needing the 16-bit field, against Go, with deterministic
    /// erasure patterns.
    #[test]
    fn gf16_amounts() {
        let mut rng = StdRng::seed_from_u64(0);
        let amounts = [
            // smallest amounts using the 16-bit field
            (256, 1, 64),
            (255, 2, 64),
            (129, 128, 64),
            // more parity than data
            (1, 256, 64),
            (4, 508, 64),
            (3, 1000, 64),
            (4096, 12288, 64),
            (1, 32768, 64),
            // not a power of two
            (300, 7, 64),
            (1000, 999, 128),
            (4096, 100, 64),
            // biggest amounts
            (40000, 16384, 64),
            (65535, 1, 64),
            (32768, 32768, 64),
        ];

        for (data_shards, parity_shards, shard_size) in amounts {
            check_amounts(&mut rng, data_shards, parity_shards, shard_size);
        }
    }

    /// Rows of celestia's extended data squares with 512 byte shares, as lumina
    /// uses them, in both fields, against Go, with deterministic erasure patterns.
    #[test]
    fn celestia_share_shapes() {
        let mut rng = StdRng::seed_from_u64(0);
        for k in [16, 64, 128, 256, 512] {
            check_amounts(&mut rng, k, k, 512);
        }
    }

    /// Compares encoding against Go and reconstructs erasure patterns.
    fn check_amounts(
        rng: &mut impl Rng,
        data_shards: usize,
        parity_shards: usize,
        shard_size: usize,
    ) {
        let total_shards = data_shards + parity_shards;
        let mut encoded = random_shards(rng, total_shards, shard_size);
        let mut expected = encoded.clone();
        encode(&mut encoded, data_shards).unwrap();
        go_leopard::encode(&mut expected, data_shards).unwrap();
        assert!(encoded == expected, "{data_shards} {parity_shards}");

        for missing in erasure_patterns(data_shards, parity_shards) {
            let mut shards = encoded.clone();
            for &idx in &missing {
                shards[idx] = vec![];
            }
            reconstruct(&mut shards, data_shards).unwrap();
            assert!(
                shards == encoded,
                "{data_shards} {parity_shards} {missing:?}"
            );
        }
    }

    /// The 16-bit field with amounts of shards which default to the 8-bit one,
    /// against Go, with deterministic erasure patterns.
    #[test]
    fn forced_gf16_amounts() {
        let mut rng = StdRng::seed_from_u64(0);
        let small = (1..=24).flat_map(|data| (1..=24).map(move |parity| (data, parity, 64)));
        let amounts = [
            // amounts used by rsema1d of celestia-app and lumina
            (4, 12, 256),
            (8, 24, 256),
            (16, 48, 512),
            (32, 96, 128),
            (64, 192, 64),
            (33, 17, 64),
            (127, 129, 64),
            // not supported by the 8-bit field
            (200, 56, 64),
            (1, 255, 64),
        ];

        for (data_shards, parity_shards, shard_size) in small.chain(amounts) {
            let total_shards = data_shards + parity_shards;
            let mut encoded = random_shards(&mut rng, total_shards, shard_size);
            let mut expected = encoded.clone();
            let codec = Leopard::<Gf16>::new(data_shards, parity_shards).unwrap();
            codec.encode(&mut encoded).unwrap();
            go_leopard::encode_gf16(&mut expected, data_shards).unwrap();
            assert!(encoded == expected, "{data_shards} {parity_shards}");

            for missing in erasure_patterns(data_shards, parity_shards) {
                let mut shards = encoded.clone();
                for &idx in &missing {
                    shards[idx] = vec![];
                }
                codec.reconstruct(&mut shards).unwrap();
                assert!(shards == encoded, "{data_shards} {parity_shards}");
            }
        }
    }

    /// Shards wide enough to be encoded and reconstructed in several chunks of columns,
    /// the last one narrower, in both fields and with the data in one or several sets
    /// of the transform size, against Go.
    #[test]
    fn column_chunks() {
        let mut rng = StdRng::seed_from_u64(0);
        // (data shards, parity shards, shard size, chunk budget of the field)
        let amounts = [
            (128, 128, 2 * 1024 + 320, GF8_CHUNK_BUDGET),
            (100, 28, 3 * 1536 + 64, GF8_CHUNK_BUDGET),
            (300, 300, 2 * 8192 + 192, gf16::GF16_CHUNK_BUDGET),
            (1000, 24, 2 * 4096 + 64, gf16::GF16_CHUNK_BUDGET),
        ];
        for (data_shards, parity_shards, shard_size, budget) in amounts {
            // encode and reconstruct have at least this many rows, so smaller chunks
            let total_shards = data_shards + parity_shards;
            assert!(chunk_size(shard_size, total_shards, budget) < shard_size);
            check_amounts(&mut rng, data_shards, parity_shards, shard_size);
        }
    }

    /// Each 64 bytes of the shards are encoded independently of the others,
    /// which holds only if elements of the fields are laid out within them.
    #[test]
    fn encode_is_column_independent() {
        const COLUMNS: usize = 5;
        let mut rng = StdRng::seed_from_u64(0);

        for (data_shards, parity_shards, gf16) in [
            (4, 4, false),
            (100, 28, false),
            (300, 7, false),
            (4, 12, true),
            (200, 56, true),
        ] {
            let mut shards = random_shards(&mut rng, data_shards + parity_shards, COLUMNS * 64);
            let original = shards.clone();
            encode_as(&mut shards, data_shards, gf16).unwrap();

            for column in 0..COLUMNS {
                let range = column * 64..(column + 1) * 64;
                let mut column: Vec<_> = original
                    .iter()
                    .map(|shard| shard[range.clone()].to_vec())
                    .collect();
                encode_as(&mut column, data_shards, gf16).unwrap();

                for (column, shard) in column.iter().zip(&shards) {
                    assert!(column[..] == shard[range.clone()]);
                }
            }
        }
    }

    /// Every possible set of missing shards.
    #[test]
    fn all_erasures_of_small_amounts() {
        let mut rng = StdRng::seed_from_u64(0);
        let amounts = [
            (1, 1),
            (1, 3),
            (2, 2),
            (3, 2),
            (2, 3),
            (4, 4),
            (5, 3),
            (3, 6),
        ];

        for gf16 in [false, true] {
            for (data_shards, parity_shards) in amounts {
                let total_shards = data_shards + parity_shards;
                let mut encoded = random_shards(&mut rng, total_shards, 64);
                encode_as(&mut encoded, data_shards, gf16).unwrap();

                for missing in 1u32..1 << total_shards {
                    let mut shards = encoded.clone();
                    for shard in (0..total_shards).filter(|i| missing >> i & 1 == 1) {
                        shards[shard] = vec![];
                    }
                    let present = total_shards - missing.count_ones() as usize;

                    let res = reconstruct_as(&mut shards, data_shards, gf16);
                    if present == 0 {
                        assert!(matches!(res, Err(LeopardError::EmptyShards)), "{res:?}");
                    } else if present < data_shards {
                        assert!(
                            matches!(res, Err(LeopardError::TooFewShards(p, d)) if p == present && d == data_shards),
                            "{data_shards} {parity_shards} {missing:b} {res:?}"
                        );
                    } else {
                        res.unwrap();
                        assert!(
                            shards == encoded,
                            "{data_shards} {parity_shards} {missing:b}"
                        );
                    }
                }
            }
        }
    }

    /// Each of the shards missing alone.
    #[test]
    fn single_erasures() {
        let mut rng = StdRng::seed_from_u64(0);

        for (data_shards, parity_shards, gf16) in [
            (100, 28, false),
            (128, 128, false),
            (129, 128, false),
            (300, 7, false),
            (4, 12, true),
            (200, 56, true),
        ] {
            let total_shards = data_shards + parity_shards;
            let mut encoded = random_shards(&mut rng, total_shards, 64);
            encode_as(&mut encoded, data_shards, gf16).unwrap();

            for missing in 0..total_shards {
                let mut shards = encoded.clone();
                shards[missing] = vec![];
                reconstruct_as(&mut shards, data_shards, gf16).unwrap();
                assert!(shards == encoded, "{data_shards} {parity_shards} {missing}");
            }
        }
    }

    #[test]
    fn reconstruct_with_all_shards_present_is_noop() {
        let mut rng = StdRng::seed_from_u64(0);
        // same as in klauspost/reedsolomon, the size is not validated in this case
        for shard_size in [64, 65] {
            // not a valid encoding
            let original = random_shards(&mut rng, 8, shard_size);

            let mut shards = original.clone();
            reconstruct(&mut shards, 4).unwrap();
            assert!(shards == original);
            Leopard::<Gf16>::new(4, 4)
                .unwrap()
                .reconstruct(&mut shards)
                .unwrap();
            assert!(shards == original);
        }
    }

    #[test]
    fn reconstruct_does_not_detect_corruption() {
        let mut rng = StdRng::seed_from_u64(0);
        let mut encoded = random_shards(&mut rng, 8, 64);
        encode(&mut encoded, 4).unwrap();

        let mut shards = encoded.clone();
        shards[5][0] ^= 1;
        shards[0] = vec![];
        reconstruct(&mut shards, 4).unwrap();

        assert!(shards[0] != encoded[0]);
    }

    /// The kernels against multiplying element by element, for every multiplier and
    /// every input.
    #[test]
    fn gf8_kernels_match_mul_log() {
        let input: Vec<u8> = (0..=u8::MAX).collect();
        for log_m in 0..=u8::MAX {
            let m = prepare(log_m);

            let mut out = vec![0u8; input.len()];
            mul(&mut out, &input, &m);
            for (&x, &product) in input.iter().zip(&out) {
                assert_eq!(product, mul_log(x, log_m), "x={x} log_m={log_m}");
            }

            let mut acc = vec![0xA5u8; input.len()];
            mul_add(&mut acc, &input, &m);
            for (&a, &product) in acc.iter().zip(&out) {
                assert_eq!(a, 0xA5 ^ product, "log_m={log_m}");
            }
        }
    }

    /// The fused butterflies against their definition: a multiply-add and a xor.
    #[test]
    fn butterflies_match_mul_add_and_xor() {
        let mut rng = StdRng::seed_from_u64(3);
        let (mut x, mut y) = (vec![0u8; 192], vec![0u8; 192]);
        for log_m in 0..=u8::MAX {
            rng.fill(&mut x[..]);
            rng.fill(&mut y[..]);
            let m = prepare(log_m);

            let (mut fx, mut fy) = (x.clone(), y.clone());
            fft2(&mut fx, &mut fy, &m);
            let (mut ex, mut ey) = (x.clone(), y.clone());
            mul_add(&mut ex, &ey, &m);
            slice_xor(&ex, &mut ey);
            assert!(fx == ex && fy == ey, "fft2, log_m={log_m}");

            let (mut fx, mut fy) = (x.clone(), y.clone());
            ifft2(&mut fx, &mut fy, &m);
            let (mut ex, mut ey) = (x.clone(), y.clone());
            slice_xor(&ex, &mut ey);
            mul_add(&mut ex, &ey, &m);
            assert!(fx == ex && fy == ey, "ifft2, log_m={log_m}");
        }
    }

    /// The 4-way butterflies, fused into one pass where the CPU has kernels, against two
    /// layers of 2-way ones, with and without multipliers.
    #[test]
    fn dit4_matches_two_layers_of_dit2() {
        let mut rng = StdRng::seed_from_u64(7);
        let muls: Vec<Option<Mul>> = (0..=u8::MAX)
            .step_by(5)
            .map(butterfly)
            .chain([None])
            .collect();
        for i in 0..muls.len() {
            let [m01, m23, m02] = [0, 1, 2].map(|j| muls[(i + 7 * j) % muls.len()]);
            for fft in [false, true] {
                let rows = random_shards(&mut rng, 4, 192);
                let mut fused = rows.clone();
                let mut refs: Vec<&mut [u8]> = fused.iter_mut().map(|r| &mut r[..]).collect();
                if fft {
                    fft_dit4(&mut refs, 1, &m01, &m23, &m02);
                } else {
                    ifft_dit4(&mut refs, 1, &m01, &m23, &m02);
                }

                let mut pairs = rows;
                let [r0, r1, r2, r3] = &mut pairs[..] else {
                    unreachable!()
                };
                if fft {
                    fft_dit2(r0, r2, &m02);
                    fft_dit2(r1, r3, &m02);
                    fft_dit2(r0, r1, &m01);
                    fft_dit2(r2, r3, &m23);
                } else {
                    ifft_dit2(r0, r1, &m01);
                    ifft_dit2(r2, r3, &m23);
                    ifft_dit2(r0, r2, &m02);
                    ifft_dit2(r1, r3, &m02);
                }
                assert!(fused == pairs, "fft={fft} i={i}");
            }
        }
    }

    /// Missing shards, parity included, are restored from all the present ones as
    /// Go does, so shards which are not a valid encoding are reconstructed the same.
    #[test]
    fn reconstruct_of_invalid_encoding_matches_go() {
        let mut rng = StdRng::seed_from_u64(0);

        for (data_shards, parity_shards, gf16) in [
            (4, 4, false),
            (100, 28, false),
            (300, 7, false),
            (4, 4, true),
            (4, 12, true),
            (200, 56, true),
        ] {
            let total_shards = data_shards + parity_shards;
            // not encoded
            let mut shards = random_shards(&mut rng, total_shards, 128);
            for missing in [0, data_shards, total_shards - 1] {
                shards[missing] = vec![];
            }
            let mut go_shards = shards.clone();

            reconstruct_as(&mut shards, data_shards, gf16).unwrap();
            if gf16 {
                go_leopard::reconstruct_gf16(&mut go_shards, data_shards).unwrap();
            } else {
                go_leopard::reconstruct(&mut go_shards, data_shards).unwrap();
            }
            assert!(shards == go_shards, "{data_shards} {parity_shards} {gf16}");
        }
    }

    /// The MODULUS as a skew means multiplying by zero and needs to be handled
    /// separately, the fft only does it where this test says it can happen.
    #[test]
    fn fft_skew_is_modulus_only_before_powers_of_two() {
        for (i, &skew) in lut::FFT_SKEW.iter().enumerate() {
            assert!((skew == MODULUS) == (i + 1).is_power_of_two(), "skew {i}");
        }
    }

    #[test]
    fn add_mod_and_sub_mod() {
        // results are reduced only partially, so the MODULUS can be returned for zero
        let modulus = MODULUS as usize;
        for a in 0..ORDER {
            for b in 0..ORDER {
                let sum = add_mod(a as u8, b as u8) as usize;
                let dif = sub_mod(a as u8, b as u8) as usize;
                assert_eq!(sum % modulus, (a + b) % modulus, "{a} + {b}");
                assert_eq!(dif % modulus, (a + modulus - b) % modulus, "{a} - {b}");
            }
        }
    }

    #[test]
    fn fwht_matches_naive_implementation() {
        let mut rng = StdRng::seed_from_u64(0);
        let modulus = MODULUS as usize;

        // every power of two size, an odd number of layers ends with a single one
        for m in (0..=ORDER.ilog2()).map(|bits| 1usize << bits) {
            let truncations = [0, 1, 2, 3, 4, 5, 64, 127, 128, 129].into_iter();
            let truncations = truncations.chain(m.saturating_sub(4)..=m);

            for mtrunc in truncations.filter(|&mtrunc| mtrunc <= m) {
                // only the first mtrunc elements are non-zero
                let mut expected = vec![0; m];
                for x in &mut expected[..mtrunc] {
                    *x = rng.random_range(0..ORDER);
                }
                let mut data: Vec<u8> = expected.iter().map(|&x| x as u8).collect();

                let mut dist = 1;
                while dist < m {
                    for start in (0..m).step_by(2 * dist) {
                        for i in start..start + dist {
                            let (a, b) = (expected[i], expected[i + dist]);
                            expected[i] = (a + b) % modulus;
                            expected[i + dist] = (a + modulus - b % modulus) % modulus;
                        }
                    }
                    dist *= 2;
                }

                fwht(&mut data, m, mtrunc);

                let data: Vec<usize> = data.into_iter().map(|x| x as usize % modulus).collect();
                assert!(data == expected, "fwht of {m} truncated to {mtrunc}");
            }
        }
    }

    /// The decoder evaluates the error locator on its n rows, folding log_walsh,
    /// instead of on the whole field and truncating.
    #[test]
    fn error_locator_matches_full_order_evaluation() {
        let mut rng = StdRng::seed_from_u64(0);
        let reduce = |x: &u8| x % MODULUS;

        for n in (1..=ORDER.ilog2()).map(|bits| 1usize << bits) {
            for _ in 0..100 {
                let mtrunc = rng.random_range(1..=n);
                let mut err_locs = vec![0u8; n];
                for err_loc in &mut err_locs[..mtrunc] {
                    *err_loc = rng.random_range(0..2);
                }

                let mut expected = err_locs.clone();
                expected.resize(ORDER, 0);
                fwht(&mut expected, ORDER, mtrunc);
                for (err, &log_walsh) in expected.iter_mut().zip(lut::LOG_WALSH.iter()) {
                    *err = mul_mod(*err, log_walsh);
                }
                fwht(&mut expected, ORDER, ORDER);

                eval_error_locator(&mut err_locs, mtrunc);

                assert!(
                    err_locs
                        .iter()
                        .map(reduce)
                        .eq(expected[..n].iter().map(reduce)),
                    "n={n} mtrunc={mtrunc}"
                );
            }
        }
    }

    /// Logarithms are reduced only partially, so the MODULUS can stand for 0.
    #[test]
    fn prepare_modulus_is_prepare_zero() {
        assert_eq!(prepare(0), prepare(MODULUS));
    }

    /// The table of multipliers from the build script, against the products computed here.
    #[test]
    fn prepare_matches_mul_log() {
        for log_m in 0..=u8::MAX {
            let m: Mul = std::array::from_fn(|bit| mul_log(1 << bit, log_m));
            assert_eq!(prepare(log_m), m, "log_m={log_m}");
        }
    }

    /// Hashes of the encoded shards for fixed inputs, to notice a change
    /// of the encoding without the need of Go.
    #[test]
    fn golden_vectors() {
        // (data shards, parity shards, shard size, forced 16-bit field, hash)
        let vectors = [
            (1, 1, 64, false, 0x4ac2cdded9b393a5),
            (4, 4, 64, false, 0x0c9ba6f083158249),
            (3, 5, 128, false, 0x1b1337c8838327a5),
            (100, 28, 192, false, 0xe76307ba06cc64da),
            (128, 128, 64, false, 0xfa5c83dc29b9be69),
            (32, 96, 64, false, 0x169f2133122a821c),
            (255, 1, 64, false, 0x718fc659e5191e35),
            (256, 1, 64, false, 0x9af1622558e858ed),
            (129, 128, 64, false, 0xe686c365bf965011),
            (1000, 999, 128, false, 0x2a7242c639487dea),
            (4096, 12288, 64, false, 0x709abff78861542b),
            (32768, 32768, 64, false, 0x6bdc63e4ba38114d),
            (1, 1, 64, true, 0x4ac2cdded9b393a5),
            (4, 4, 64, true, 0xf1893083a0bbfd35),
            (4, 12, 256, true, 0xe71aeafd5e15313e),
            (16, 48, 512, true, 0xd12f36799575e651),
            (200, 56, 64, true, 0xdc1c82ce9f0a3889),
        ];

        for (data_shards, parity_shards, shard_size, gf16, expected) in vectors {
            let mut shards = golden_shards(data_shards + parity_shards, shard_size);
            encode_as(&mut shards, data_shards, gf16).unwrap();
            assert_eq!(
                fnv1a(&shards),
                expected,
                "{data_shards} {parity_shards} {shard_size} {gf16}"
            );
        }
    }

    #[test]
    fn error_variants() {
        use LeopardError::*;

        let shards = |n, size| vec![vec![0u8; size]; n];
        let with_missing = |mut s: Vec<Vec<u8>>, missing: usize| {
            for shard in &mut s[..missing] {
                shard.clear();
            }
            s
        };

        let res = encode(&mut shards(65537, 64), 40000);
        assert!(matches!(res, Err(MaxShardNumberExceeded(65537))), "{res:?}");
        let res = reconstruct(&mut shards(65537, 64), 40000);
        assert!(matches!(res, Err(MaxShardNumberExceeded(65537))), "{res:?}");

        for (total, data) in [(4, 0), (4, 4), (4, 5), (0, 0)] {
            let res = encode(&mut shards(total, 64), data);
            assert!(
                matches!(res, Err(InvalidDataShards(d, t)) if d == data && t == total),
                "{res:?}"
            );
            let res = reconstruct(&mut with_missing(shards(total, 64), total.min(1)), data);
            assert!(
                matches!(res, Err(InvalidDataShards(d, t)) if d == data && t == total),
                "{res:?}"
            );
        }

        let res = encode(&mut shards(256, 64), 200);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(200, 56))),
            "{res:?}"
        );
        let res = reconstruct(&mut with_missing(shards(256, 64), 1), 200);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(200, 56))),
            "{res:?}"
        );
        let res = encode(&mut shards(256, 64), 127);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(127, 129))),
            "{res:?}"
        );
        let res = encode(&mut shards(65535, 64), 40000);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(40000, 25535))),
            "{res:?}"
        );
        let res = reconstruct(&mut with_missing(shards(65535, 64), 1), 40000);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(40000, 25535))),
            "{res:?}"
        );
        let res = encode(&mut shards(65536, 64), 32769);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(32769, 32767))),
            "{res:?}"
        );
        let res = reconstruct(&mut with_missing(shards(65536, 64), 1), 32769);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(32769, 32767))),
            "{res:?}"
        );
        // too many for the 8-bit field only
        let res = Leopard::<Gf8>::new(200, 56);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(200, 56))),
            "{res:?}"
        );
        let codec = Leopard::<Gf16>::new(200, 56).unwrap();
        codec.encode(&mut shards(256, 64)).unwrap();
        codec
            .reconstruct(&mut with_missing(shards(256, 64), 1))
            .unwrap();
        let res = Leopard::<Gf16>::new(40000, 25535);
        assert!(
            matches!(res, Err(UnsupportedShardsAmounts(40000, 25535))),
            "{res:?}"
        );
        let res = Leopard::<Gf16>::new(65536, 1);
        assert!(matches!(res, Err(MaxShardNumberExceeded(65537))), "{res:?}");
        for (data, parity) in [(0, 4), (4, 0), (usize::MAX, 1)] {
            let res = Leopard::<Gf16>::new(data, parity);
            assert!(res.is_err(), "{data} {parity} {res:?}");
        }
        let res = Leopard::<Gf16>::new(2, 2)
            .unwrap()
            .reconstruct(&mut with_missing(shards(4, 64), 3));
        assert!(matches!(res, Err(TooFewShards(1, 2))), "{res:?}");
        let codec = Leopard::<Gf8>::new(2, 2).unwrap();
        let res = codec.encode(&mut shards(5, 64));
        assert!(matches!(res, Err(ShardNumberMismatch(5, 4))), "{res:?}");
        let res = codec.reconstruct(&mut with_missing(shards(3, 64), 1));
        assert!(matches!(res, Err(ShardNumberMismatch(3, 4))), "{res:?}");

        let res = encode(&mut shards(4, 0), 2);
        assert!(matches!(res, Err(EmptyShards)), "{res:?}");

        let mut unequal = shards(4, 64);
        unequal[3] = vec![0; 128];
        let res = encode(&mut unequal.clone(), 2);
        assert!(matches!(res, Err(UnequalShardsLengths)), "{res:?}");
        let res = reconstruct(&mut with_missing(unequal, 1), 2);
        assert!(matches!(res, Err(UnequalShardsLengths)), "{res:?}");

        let res = encode(&mut shards(4, 65), 2);
        assert!(matches!(res, Err(InvalidShardSize(65))), "{res:?}");
        let res = reconstruct(&mut with_missing(shards(4, 65), 1), 2);
        assert!(matches!(res, Err(InvalidShardSize(65))), "{res:?}");

        let res = reconstruct(&mut with_missing(shards(4, 64), 3), 2);
        assert!(matches!(res, Err(TooFewShards(1, 2))), "{res:?}");
    }

    #[test]
    fn error_messages() {
        use LeopardError::*;

        let messages = [
            (
                MaxShardNumberExceeded(65537),
                "Maximum shard number (65536) exceeded: 65537",
            ),
            (
                InvalidDataShards(5, 4),
                "Invalid number of data shards (5) for 4 total shards",
            ),
            (
                UnsupportedShardsAmounts(200, 56),
                "Unsupported number of data (200) and parity (56) shards",
            ),
            (
                InvalidShardSize(65),
                "Shard size (65) should be a multiple of 64",
            ),
            (
                TooFewShards(1, 2),
                "Too few shards (1) to reconstruct data, at least 2 needed",
            ),
            (ShardNumberMismatch(5, 4), "Got 5 shards, expected 4"),
        ];
        for (error, message) in messages {
            assert_eq!(error.to_string(), message);
        }
    }

    #[test]
    fn shards_in_different_containers() {
        let mut rng = StdRng::seed_from_u64(0);
        let mut vecs = random_shards(&mut rng, 8, 64);

        let mut arrays: Vec<[u8; 64]> = vecs.iter().map(|s| s[..].try_into().unwrap()).collect();
        let mut boxes: Vec<Box<[u8]>> = vecs.iter().map(|s| s[..].into()).collect();
        let mut flat = vecs.concat();
        let mut slices: Vec<&mut [u8]> = flat.chunks_mut(64).collect();

        encode(&mut vecs, 4).unwrap();
        encode(&mut arrays, 4).unwrap();
        encode(&mut boxes, 4).unwrap();
        encode(&mut slices, 4).unwrap();

        assert!(vecs.iter().eq(arrays.iter()));
        assert!(vecs.concat() == boxes.concat());
        assert!(vecs.concat() == flat);

        let mut shards = vecs.clone();
        shards[1].clear();
        shards[6].clear();
        let mut refs: Vec<&mut Vec<u8>> = shards.iter_mut().collect();
        reconstruct(&mut refs, 4).unwrap();
        assert!(shards == vecs);
    }

    #[test]
    fn overflow_detection() {
        for data_shards in 1..ORDER {
            for parity_shards in 1..=ORDER - data_shards {
                let total_shards = data_shards + parity_shards;

                let overflow = is_encode_buf_overflow(data_shards, parity_shards, ORDER);

                let result = catch_unwind(|| {
                    let mut shards = vec![vec![0u8; 64]; total_shards];
                    let mut shards_ref: Vec<_> = shards
                        .iter_mut()
                        .map(|shard| shard.as_mut_slice())
                        .collect();
                    encode_inner(&mut shards_ref, data_shards, 64);
                });

                assert_eq!(result.is_err(), overflow, "{data_shards} {parity_shards}");
            }
        }
    }

    /// The 16-bit counterpart of `overflow_detection`, on the boundaries only.
    #[test]
    fn overflow_detection_gf16() {
        for bits in 2..BITS * 2 {
            let m = 1 << bits;

            for (data_shards, parity_shards, overflow) in [
                (gf16::ORDER - m, m, false),
                (gf16::ORDER - m + 1, m - 1, true),
            ] {
                let total_shards = data_shards + parity_shards;
                assert_eq!(
                    is_encode_buf_overflow(data_shards, parity_shards, gf16::ORDER),
                    overflow,
                    "{data_shards} {parity_shards}"
                );

                let res = encode(&mut vec![vec![0u8; 64]; total_shards], data_shards);
                if overflow {
                    assert!(
                        matches!(res, Err(LeopardError::UnsupportedShardsAmounts(..))),
                        "{data_shards} {parity_shards} {res:?}"
                    );
                } else {
                    res.unwrap();
                }

                let result = catch_unwind(|| {
                    let mut shards = vec![vec![0u8; 64]; total_shards];
                    let mut shards_ref: Vec<_> = shards
                        .iter_mut()
                        .map(|shard| shard.as_mut_slice())
                        .collect();
                    Gf16::encode(&mut shards_ref, data_shards, 64);
                });
                assert_eq!(result.is_err(), overflow, "{data_shards} {parity_shards}");
            }
        }
    }

    /// Which amounts of shards a [`TestCase`] has.
    #[derive(Debug, Default)]
    enum Amounts {
        /// Supported by the 8-bit field.
        #[default]
        Gf8,
        /// Needing the 16-bit field.
        Gf16,
        /// Defaulting to the 8-bit field, including the ones it can't handle.
        ForcedGf16,
        /// Any for the 16-bit field. Slow, to be used with few cases.
        Large,
    }

    #[derive(Arbitrary, Debug)]
    #[arbitrary(args = Amounts)]
    #[filter(!is_encode_buf_overflow(#data_shards, #parity_shards, match *args {
        Amounts::Gf8 => ORDER,
        _ => gf16::ORDER,
    }))]
    struct TestCase {
        #[strategy(match *args {
            Amounts::Gf8 | Amounts::ForcedGf16 => 1..=ORDER - 1,
            Amounts::Gf16 => 1..=2048,
            Amounts::Large => 1..=gf16::ORDER - 1,
        })]
        data_shards: usize,

        #[strategy(match *args {
            Amounts::Gf8 | Amounts::ForcedGf16 => 1..=ORDER - #data_shards,
            Amounts::Gf16 => (ORDER + 1).saturating_sub(#data_shards).max(1)..=2048,
            Amounts::Large => 1..=gf16::ORDER - #data_shards,
        })]
        parity_shards: usize,

        #[strategy(1..=match *args {
            Amounts::Gf8 => 1023usize,
            Amounts::Gf16 | Amounts::ForcedGf16 => 16,
            Amounts::Large => 2,
        })]
        #[map(|x| x * 64)]
        shard_size: usize,

        seed: u64,
    }

    /// The work buffer is reused between calls without zeroing: fill it with garbage
    /// before every call and check nothing depends on it.
    #[test]
    fn reused_work_mem_is_not_assumed_zeroed() {
        let poison = || put_work_mem(vec![0xA5; MAX_KEPT_WORK_MEM]);
        let mut rng = StdRng::seed_from_u64(0);

        for (data_shards, parity_shards, shard_size, gf16) in [
            (3, 3, 64, false),
            (3, 3, 64, true),
            (5, 3, 64, false),
            (16, 4, 64, false),
            (100, 28, 128, false),
            (100, 28, 128, true),
            (190, 50, 64, false),
            (300, 7, 64, false),
            (256, 256, 512, false),
        ] {
            let total_shards = data_shards + parity_shards;
            let case = format!("{data_shards} {parity_shards} {shard_size} {gf16}");
            let data = random_shards(&mut rng, total_shards, shard_size);

            put_work_mem(vec![0; MAX_KEPT_WORK_MEM]);
            let mut expected = data.clone();
            encode_as(&mut expected, data_shards, gf16).unwrap();

            poison();
            let mut shards = data;
            encode_as(&mut shards, data_shards, gf16).unwrap();
            assert!(shards == expected, "{case}");

            for missing in [1, parity_shards] {
                for idx in index::sample(&mut rng, total_shards, missing) {
                    shards[idx].clear();
                }
                poison();
                reconstruct_as(&mut shards, data_shards, gf16).unwrap();
                assert!(shards == expected, "{case} {missing}");
            }
        }
    }

    /// Only buffers up to the limit are kept, and growing one doesn't over-allocate.
    #[test]
    fn work_mem_retention() {
        let kept = || {
            WORK_MEM.with(|cell| {
                let work_mem = cell.take();
                let capacity = work_mem.capacity();
                cell.set(work_mem);
                capacity
            })
        };

        let slack = WORK_ALIGN - 1;
        for len in [
            576 << 10,
            MAX_KEPT_WORK_MEM - 64 - slack,
            MAX_KEPT_WORK_MEM - slack,
        ] {
            put_work_mem(take_work_mem(len));
            assert_eq!(kept(), len + slack);
        }

        put_work_mem(take_work_mem(64));
        assert_eq!(kept(), MAX_KEPT_WORK_MEM);

        put_work_mem(take_work_mem(MAX_KEPT_WORK_MEM + 1));
        assert_eq!(kept(), MAX_KEPT_WORK_MEM);

        WORK_MEM.set(Vec::new());
        put_work_mem(take_work_mem(MAX_KEPT_WORK_MEM + 1));
        assert_eq!(kept(), 0);
    }

    /// Encoding and reconstructing from a thread local destructor which runs after
    /// the work buffer was destroyed.
    #[test]
    fn work_mem_after_thread_local_destruction() {
        use std::sync::atomic::{AtomicBool, Ordering};

        static ROUND_TRIP_OK: AtomicBool = AtomicBool::new(false);

        struct EncodesOnDrop;

        impl Drop for EncodesOnDrop {
            fn drop(&mut self) {
                let mut shards = random_shards(&mut StdRng::seed_from_u64(0), 8, 64);
                encode(&mut shards, 5).unwrap();
                let expected = shards.clone();
                shards[0].clear();
                shards[6].clear();
                reconstruct(&mut shards, 5).unwrap();
                ROUND_TRIP_OK.store(shards == expected, Ordering::SeqCst);
            }
        }

        thread_local! {
            static ENCODES_ON_DROP: EncodesOnDrop = const { EncodesOnDrop };
        }

        std::thread::spawn(|| {
            // destructors run in reverse order of registration, so `WORK_MEM`,
            // first used after this, is destroyed before `ENCODES_ON_DROP`
            ENCODES_ON_DROP.with(|_| ());
            encode(&mut vec![vec![0u8; 64]; 4], 2).unwrap();
            assert!(WORK_MEM.with(|cell| {
                let work_mem = cell.take();
                let kept = work_mem.capacity() != 0;
                cell.set(work_mem);
                kept
            }));
        })
        .join()
        .unwrap();

        assert!(ROUND_TRIP_OK.load(Ordering::SeqCst));
    }

    fn encode_as(shards: &mut [Vec<u8>], data_shards: usize, gf16: bool) -> Result<()> {
        if gf16 {
            Leopard::<Gf16>::new(data_shards, shards.len().saturating_sub(data_shards))?
                .encode(shards)
        } else {
            encode(shards, data_shards)
        }
    }

    fn reconstruct_as(shards: &mut [Vec<u8>], data_shards: usize, gf16: bool) -> Result<()> {
        if gf16 {
            Leopard::<Gf16>::new(data_shards, shards.len().saturating_sub(data_shards))?
                .reconstruct(shards)
        } else {
            reconstruct(shards, data_shards)
        }
    }

    fn go_encode_as(shards: &mut [Vec<u8>], data_shards: usize, gf16: bool) {
        if gf16 {
            go_leopard::encode_gf16(shards, data_shards).unwrap()
        } else {
            go_leopard::encode(shards, data_shards).unwrap()
        }
    }

    /// Deterministic erasures of as many shards as can be lost: all the parity,
    /// the leading shards, the trailing data (wrapping around to the trailing parity
    /// if there is more parity than data) and shards spread evenly. Patterns which
    /// coincide, such as the leading shards and the trailing data with as much parity
    /// as data, are returned once.
    fn erasure_patterns(data_shards: usize, parity_shards: usize) -> Vec<Vec<usize>> {
        let total_shards = data_shards + parity_shards;
        let mut patterns = vec![
            (data_shards..total_shards).collect(),
            (0..parity_shards).collect(),
            (0..parity_shards)
                .map(|i| (data_shards + total_shards - parity_shards + i) % total_shards)
                .collect(),
            (0..parity_shards)
                .map(|i| i * total_shards / parity_shards)
                .collect(),
        ];
        patterns.sort();
        patterns.dedup();
        patterns
    }

    /// Shards filled by xorshift, to not depend on the algorithm of the rand crate.
    fn golden_shards(shards: usize, shard_size: usize) -> Vec<Vec<u8>> {
        let mut state = (shards as u64) << 32 | shard_size as u64;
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

    fn fnv1a(shards: &[Vec<u8>]) -> u64 {
        shards
            .iter()
            .flatten()
            .fold(0xcbf29ce484222325, |hash, &byte| {
                (hash ^ byte as u64).wrapping_mul(0x100000001b3)
            })
    }

    fn random_shards(rng: &mut impl Rng, shards: usize, shard_size: usize) -> Vec<Vec<u8>> {
        (0..shards)
            .map(|_| {
                let mut shard = vec![0; shard_size];
                Fill::fill(shard.as_mut_slice(), rng);
                shard
            })
            .collect()
    }

    pub(crate) fn xor(a: &[u8], b: &[u8]) -> Vec<u8> {
        a.iter().zip(b).map(|(a, b)| a ^ b).collect()
    }

    pub(crate) type MulKernel = unsafe fn(&mut [u8], &[u8], &Mul);
    pub(crate) type ButterflyKernel = unsafe fn(&mut [u8], &mut [u8], &Mul);

    /// Each kernel against `mul64`, `mul` as `[=, ^=]` and `butterfly` as `[ifft, fft]`,
    /// for every multiplier. Only for kernels the CPU has.
    pub(crate) fn check_kernels(mul: [MulKernel; 2], butterfly: [ButterflyKernel; 2]) {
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
}
