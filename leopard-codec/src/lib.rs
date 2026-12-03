#![doc = include_str!("../README.md")]

use std::marker::PhantomData;

use bytes::{Buf, BufMut};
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

mod gf16;
/// lookup tables
mod lut;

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
    /// # Errors
    ///
    /// If the amount of shards differs from the one of the codec,
    /// or shards were of incorrect or different lengths.
    pub fn encode(&self, shards: &mut [impl AsMut<[u8]>]) -> Result<()> {
        self.check_shard_number(shards.len())?;

        let mut shards: Vec<&mut [u8]> = shards.iter_mut().map(|shard| shard.as_mut()).collect();
        let shard_size = check_shards(&shards, false)?;

        if shard_size % 64 != 0 {
            return Err(LeopardError::InvalidShardSize(shard_size));
        }

        encode_inner::<F>(&mut shards, self.data_shards, shard_size);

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
        if present_shards == shards.len() {
            // all shards present, nothing to do
            return Ok(());
        }

        // Check if we have enough to reconstruct.
        if present_shards < data_shards {
            return Err(LeopardError::TooFewShards(present_shards, data_shards));
        }

        if shard_size % 64 != 0 {
            return Err(LeopardError::InvalidShardSize(shard_size));
        }

        reconstruct_inner::<F>(&mut shards, data_shards, shard_size);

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

fn encode_inner<F: Field>(shards: &mut [&mut [u8]], data_shards: usize, shard_size: usize) {
    let parity_shards = shards.len() - data_shards;

    let m = ceil_pow2(parity_shards);
    let mtrunc = m.min(data_shards);

    // 'work' is a temporary buffer where the parity shards are computed.
    // the first half of it is where the resulting parity shards will end up.
    let mut work_mem = vec![0; 2 * m * shard_size];
    let mut work: Vec<_> = work_mem.chunks_exact_mut(shard_size).collect();

    let skew_lut = &F::fft_skew()[m - 1..];

    // copy the input to the work table
    for (shard, work) in shards[data_shards..].iter().zip(work.iter_mut()) {
        work.copy_from_slice(shard);
    }

    ifft_dit_encoder::<F>(
        &shards[..data_shards],
        mtrunc,
        &mut work,
        None, // No xor output
        m,
        skew_lut,
    );

    let last_count = data_shards % m;

    // goto skip_body
    if m < data_shards {
        let (xor_out, work) = work.split_at_mut(m);
        let mut n = m;

        // for sets of m data pieces
        while n <= data_shards - m {
            // work <- work xor IFFT(data + i, m, m + i)
            ifft_dit_encoder::<F>(&shards[n..], m, work, Some(xor_out), m, &skew_lut[n..]);
            n += m;
        }

        // Handle final partial set of m pieces:
        if last_count != 0 {
            ifft_dit_encoder::<F>(
                &shards[n..],
                last_count,
                work,
                Some(xor_out),
                m,
                &skew_lut[n..],
            );
        }
    }

    // work <- FFT(work, m, 0)
    fft_dit::<F>(&mut work, parity_shards, m, F::fft_skew());

    for (shard, work) in shards[data_shards..].iter_mut().zip(work.iter()) {
        shard.copy_from_slice(work);
    }
}

/// Validates shards amounts.
fn check_params(total_shards: usize, data_shards: usize, order: usize) -> Result<()> {
    if total_shards > gf16::ORDER {
        return Err(LeopardError::MaxShardNumberExceeded(total_shards));
    }
    if data_shards == 0 || data_shards >= total_shards {
        return Err(LeopardError::InvalidDataShards(data_shards, total_shards));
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
/// works on `ceil_pow2(m + data_shards)` rows with order-sized error locators.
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

fn reconstruct_inner<F: Field>(shards: &mut [&mut Vec<u8>], data_shards: usize, shard_size: usize) {
    let parity_shards = shards.len() - data_shards;

    // TODO: errorbitfields for avoiding unnecessary fft steps
    // orig:
    // Use only if we are missing less than 1/4 parity,
    // And we are restoring a significant amount of data.
    // useBits := r.totalShards-numberPresent <= r.parityShards/4 && shardSize*r.totalShards >= 64<<10

    let m = ceil_pow2(parity_shards);
    let n = ceil_pow2(m + data_shards);

    // save the info which shards were empty
    let empty_shards_mask: Vec<_> = shards.iter().map(|shard| shard.is_empty()).collect();
    // and recreate them
    for shard in shards.iter_mut().filter(|shard| shard.is_empty()) {
        shard.resize(shard_size, 0);
    }

    let one = F::Elem::from(1);
    let mut err_locs = vec![F::Elem::default(); F::ORDER];

    for (&is_empty, err_loc) in empty_shards_mask
        .iter()
        .skip(data_shards)
        .zip(err_locs.iter_mut())
    {
        if is_empty {
            *err_loc = one;
        }
    }

    for err in &mut err_locs[parity_shards..m] {
        *err = one;
    }

    for (&is_empty, err_loc) in empty_shards_mask
        .iter()
        .take(data_shards)
        .zip(err_locs[m..].iter_mut())
    {
        if is_empty {
            *err_loc = one;
        }
    }

    // TODO: No inversion...

    // Evaluate error locator polynomial8
    fwht::<F>(&mut err_locs, m + data_shards);

    for (err, &log_walsh) in err_locs.iter_mut().zip(F::log_walsh()) {
        *err = F::mul_mod(*err, log_walsh);
    }

    fwht::<F>(&mut err_locs, F::ORDER);

    let mut work_mem = vec![0u8; shard_size * n];
    let mut work: Vec<_> = work_mem.chunks_exact_mut(shard_size).collect();

    for i in 0..parity_shards {
        if !empty_shards_mask[i + data_shards] {
            F::mul(work[i], shards[i + data_shards], err_locs[i]);
        } else {
            work[i].fill(0);
        }
    }
    for work in work.iter_mut().take(m).skip(parity_shards) {
        work.fill(0);
    }

    // work <- original data
    for i in 0..data_shards {
        if !empty_shards_mask[i] {
            F::mul(work[m + i], shards[i], err_locs[m + i])
        } else {
            work[m + i].fill(0);
        }
    }
    for work in work.iter_mut().take(n).skip(m + data_shards) {
        work.fill(0);
    }

    // work <- IFFT(work, n, 0)
    ifft_dit_decoder::<F>(m + data_shards, &mut work, n, F::fft_skew());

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
    fft_dit::<F>(&mut work, m + data_shards, n, F::fft_skew());

    // Reveal erasures
    //
    //  Original = -ErrLocator * FFT( Derivative( IFFT( ErrLocator * ReceivedData ) ) )
    //  mul_mem(x, y, log_m, ) equals x[] = y[] * log_m
    //
    // mem layout: [Recovery Data (Power of Two = M)] [Original Data (K)] [Zero Padding out to N]
    for (i, shard) in shards.iter_mut().enumerate() {
        if !empty_shards_mask[i] {
            continue;
        }

        if i >= data_shards {
            // parity shard
            F::mul(
                shard,
                work[i - data_shards],
                F::sub_mod(F::MODULUS, err_locs[i - data_shards]),
            );
        } else {
            // data shard
            F::mul(shard, work[i + m], F::sub_mod(F::MODULUS, err_locs[i + m]));
        }
    }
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
    /// The parts of the leopard algorithm which depend on the finite field.
    pub trait Field {
        /// Field element, logarithms of the elements are of the same type.
        type Elem: Copy + PartialEq + Default + From<u8> + 'static;

        /// Number of elements in the field.
        const ORDER: usize;
        /// Modulus for the operations on logarithms.
        const MODULUS: Self::Elem;

        /// `ORDER - 1` elements.
        fn fft_skew() -> &'static [Self::Elem];
        /// `ORDER` elements.
        fn log_walsh() -> &'static [Self::Elem];

        /// z = x + y (mod MODULUS), can return MODULUS
        fn add_mod(a: Self::Elem, b: Self::Elem) -> Self::Elem;
        /// z = x - y (mod MODULUS), can return MODULUS
        fn sub_mod(a: Self::Elem, b: Self::Elem) -> Self::Elem;
        /// z = x * y (mod MODULUS)
        fn mul_mod(a: Self::Elem, b: Self::Elem) -> Self::Elem;

        /// x[] ^= y[] * exp(log_m)
        fn mul_add(x: &mut [u8], y: &[u8], log_m: Self::Elem);
        /// out[] = input[] * exp(log_m)
        fn mul(out: &mut [u8], input: &[u8], log_m: Self::Elem);
    }
}

/// 8-bit field, each byte of a shard is an element.
#[derive(Debug, Clone, Copy)]
pub struct Gf8;

impl Field for Gf8 {
    type Elem = u8;

    const ORDER: usize = ORDER;
    const MODULUS: u8 = MODULUS;

    fn fft_skew() -> &'static [u8] {
        &lut::FFT_SKEW[..]
    }

    fn log_walsh() -> &'static [u8] {
        &lut::LOG_WALSH[..]
    }

    fn add_mod(a: u8, b: u8) -> u8 {
        add_mod(a, b)
    }

    fn sub_mod(a: u8, b: u8) -> u8 {
        sub_mod(a, b)
    }

    fn mul_mod(a: u8, b: u8) -> u8 {
        (a as usize * b as usize % MODULUS as usize) as u8
    }

    fn mul_add(x: &mut [u8], y: &[u8], log_m: u8) {
        x.iter_mut().zip(y.iter()).for_each(|(x, y)| {
            *x ^= lut::mul(*y, log_m);
        })
    }

    fn mul(out: &mut [u8], input: &[u8], log_m: u8) {
        let mul_lut = lut::MUL[log_m as usize];
        for (out, &input) in out.iter_mut().zip(input.iter()) {
            *out = mul_lut[input as usize];
        }
    }
}

// Decimation in time (DIT) Fast Walsh-Hadamard Transform of `F::ORDER` elements
// Unrolls pairs of layers to perform cross-layer operations in registers
// mtrunc: Number of elements that are non-zero at the front of data
fn fwht<F: Field>(data: &mut [F::Elem], mtrunc: usize) {
    // Decimation in time: Unroll 2 layers at a time
    // The order of both fields is a power of 4, so there is never a single layer left
    let mut dist: usize = 1;
    let mut dist4: usize = 4;

    while dist4 <= F::ORDER {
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

                let (t0, t1) = fwht2alt::<F>(t0, t1);
                let (t2, t3) = fwht2alt::<F>(t2, t3);
                let (t0, t2) = fwht2alt::<F>(t0, t2);
                let (t1, t3) = fwht2alt::<F>(t1, t3);

                data[offset] = t0;
                data[offset + dist] = t1;
                data[offset + dist * 2] = t2;
                data[offset + dist * 3] = t3;
            }
        }
        dist = dist4;
        dist4 <<= 2;
    }
}

// {a, b} = {a + b, a - b} (Mod Q)
#[inline]
fn fwht2alt<F: Field>(a: F::Elem, b: F::Elem) -> (F::Elem, F::Elem) {
    (F::add_mod(a, b), F::sub_mod(a, b))
}

#[inline]
const fn ceil_pow2(x: usize) -> usize {
    let bitwidth = usize::BITS;
    1 << (bitwidth - (x - 1).leading_zeros())
}

// Unrolled IFFT for encoder
fn ifft_dit_encoder<F: Field>(
    data: &[impl AsRef<[u8]>],
    mtrunc: usize,
    work: &mut [&mut [u8]],
    xor_output: Option<&mut [&mut [u8]]>,
    m: usize,
    skew_lut: &[F::Elem],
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
            let log_m01 = skew_lut[iend];
            let log_m02 = skew_lut[iend + dist];
            let log_m23 = skew_lut[iend + dist * 2];

            // For each set of dist elements:
            // NOTE: this is compatible with klauspost/reedsolomon but diverages from catid/leopard
            for i in r..iend {
                ifft_dit4::<F>(&mut work[i..], dist, log_m01, log_m23, log_m02);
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

        // never the MODULUS, as its index is not a power of two minus one
        let log_m = skew_lut[dist];

        let (x, y) = work.split_at_mut(dist);
        for i in 0..dist {
            ifft_dit2::<F>(x[i], y[i], log_m);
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
fn ifft_dit_decoder<F: Field>(
    mtrunc: usize,
    work: &mut [&mut [u8]],
    m: usize,
    skew_lut: &[F::Elem],
) {
    // Decimation in time: Unroll 2 layers at a time
    let mut dist = 1;
    let mut dist4 = 4;

    while dist4 <= m {
        // For each set of dist*4 elements:
        for r in (0..mtrunc).step_by(dist4) {
            let iend = r + dist;
            let log_m01 = skew_lut[iend - 1];
            let log_m02 = skew_lut[iend + dist - 1];
            let log_m23 = skew_lut[iend + 2 * dist - 1];

            // For each set of dist elements:
            for i in r..iend {
                ifft_dit4::<F>(&mut work[i..], dist, log_m01, log_m23, log_m02);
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
        debug_assert!(skew_lut[dist - 1] == F::MODULUS);

        let (input, output) = work.split_at_mut(dist);
        slices_xor(&mut output[..dist], input.iter_mut().map(|elem| &**elem));
    }
}

fn ifft_dit4<F: Field>(
    work: &mut [&mut [u8]],
    dist: usize,
    log_m01: F::Elem,
    log_m23: F::Elem,
    log_m02: F::Elem,
) {
    // TODO: support AVX2 if enabled
    // No simd version

    let (dist0, dist1) = work.split_at_mut(dist);
    let (dist1, dist2) = dist1.split_at_mut(dist);
    let (dist2, dist3) = dist2.split_at_mut(dist);

    // First layer:
    if log_m01 == F::MODULUS {
        slice_xor(&*dist0[0], dist1[0]);
    } else {
        ifft_dit2::<F>(dist0[0], dist1[0], log_m01);
    }

    // never the MODULUS, as its index is not a power of two minus one
    ifft_dit2::<F>(dist2[0], dist3[0], log_m23);

    // Second layer:
    if log_m02 == F::MODULUS {
        slice_xor(&*dist0[0], dist2[0]);
        slice_xor(&*dist1[0], dist3[0]);
    } else {
        ifft_dit2::<F>(dist0[0], dist2[0], log_m02);
        ifft_dit2::<F>(dist1[0], dist3[0], log_m02);
    }
}

fn ifft_dit2<F: Field>(x: &mut [u8], y: &mut [u8], log_m: F::Elem) {
    slice_xor(&*x, y);
    F::mul_add(x, y, log_m);
}

// In-place FFT for encoder and decoder
fn fft_dit<F: Field>(work: &mut [&mut [u8]], mtrunc: usize, m: usize, skew_lut: &[F::Elem]) {
    // Decimation in time: Unroll 2 layers at a time
    let mut dist4 = m;
    let mut dist = m >> 2;

    while dist != 0 {
        // For each set of dist*4 elements:
        for r in (0..mtrunc).step_by(dist4) {
            let iend = r + dist;
            let log_m01 = skew_lut[iend - 1];
            let log_m02 = skew_lut[iend + dist - 1];
            let log_m23 = skew_lut[iend + 2 * dist - 1];

            // For each set of dist elements:
            for i in r..iend {
                fft_dit4::<F>(&mut work[i..], dist, log_m01, log_m23, log_m02);
            }
        }

        dist4 = dist;
        dist >>= 2;
    }

    // If there is one layer left:
    if dist4 == 2 {
        for r in (0..mtrunc).step_by(2) {
            let log_m = skew_lut[r];
            let (x, y) = work.split_at_mut(r + 1);

            if log_m == F::MODULUS {
                slice_xor(&*x[r], y[0]);
            } else {
                fft_dit2::<F>(x[r], y[0], log_m);
            }
        }
    }
}

// 4-way butterfly
fn fft_dit4<F: Field>(
    work: &mut [&mut [u8]],
    dist: usize,
    log_m01: F::Elem,
    log_m23: F::Elem,
    log_m02: F::Elem,
) {
    // TODO: support AVX2 if enabled
    // No simd version

    // First layer:
    let (dist0, dist1) = work.split_at_mut(dist);
    let (dist1, dist2) = dist1.split_at_mut(dist);
    let (dist2, dist3) = dist2.split_at_mut(dist);

    // First layer:
    if log_m02 == F::MODULUS {
        slice_xor(&*dist0[0], dist2[0]);
        slice_xor(&*dist1[0], dist3[0]);
    } else {
        fft_dit2::<F>(dist0[0], dist2[0], log_m02);
        fft_dit2::<F>(dist1[0], dist3[0], log_m02);
    }

    // Second layer:
    if log_m01 == F::MODULUS {
        slice_xor(&*dist0[0], dist1[0]);
    } else {
        fft_dit2::<F>(dist0[0], dist1[0], log_m01);
    }

    // never the MODULUS, as its index is not a power of two minus one
    fft_dit2::<F>(dist2[0], dist3[0], log_m23);
}

// 2-way butterfly forward
fn fft_dit2<F: Field>(x: &mut [u8], y: &mut [u8], log_m: F::Elem) {
    F::mul_add(x, y, log_m);
    slice_xor(&*x, y);
}

fn slices_xor(output: &mut [&mut [u8]], input: impl Iterator<Item = impl Buf>) {
    output
        .iter_mut()
        .zip(input)
        .for_each(|(out, inp)| slice_xor(inp, out));
}

// the size of shards is always a multiple of 64
fn slice_xor(mut input: impl Buf, mut output: &mut [u8]) {
    // TODO: this unroll is inherited from go code, however it might not be needed
    while output.remaining_mut() >= 32 && input.remaining() >= 32 {
        let mut output_buf = &*output;
        let v0 = output_buf.get_u64_le() ^ input.get_u64_le();
        let v1 = output_buf.get_u64_le() ^ input.get_u64_le();
        let v2 = output_buf.get_u64_le() ^ input.get_u64_le();
        let v3 = output_buf.get_u64_le() ^ input.get_u64_le();

        output.put_u64_le(v0);
        output.put_u64_le(v1);
        output.put_u64_le(v2);
        output.put_u64_le(v3);
    }
}

#[cfg(test)]
mod tests {
    use std::panic::catch_unwind;

    use proptest::{collection, option, sample};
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
        go_encode_as(&mut expected, data_shards, shard_size, gf16);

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
            // an extended data square of celestia with 512 bytes shares
            (256, 256, 512),
            (512, 512, 512),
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
        go_leopard::encode(&mut expected, data_shards, shard_size).unwrap();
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
            go_leopard::encode_gf16(&mut expected, data_shards, shard_size).unwrap();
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
                    if present < data_shards {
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

    /// The MODULUS as a skew means multiplying by zero and needs to be handled
    /// separately, the fft only does it where this test says it can happen.
    #[test]
    fn fft_skew_is_modulus_only_before_powers_of_two() {
        fn check<F: Field>() {
            for (i, &skew) in F::fft_skew().iter().enumerate() {
                assert!(
                    (skew == F::MODULUS) == (i + 1).is_power_of_two(),
                    "skew {i}"
                );
            }
        }
        check::<Gf8>();
        check::<Gf16>();
    }

    #[test]
    fn add_mod_and_sub_mod() {
        // results are reduced only partially, so the MODULUS can be returned for zero
        fn check<F: Field>(a_values: impl Iterator<Item = usize>)
        where
            F::Elem: TryFrom<usize> + Into<usize>,
        {
            let modulus: usize = F::MODULUS.into();
            let elem = |x: usize| F::Elem::try_from(x).ok().unwrap();

            for a in a_values {
                for b in 0..F::ORDER {
                    let sum: usize = F::add_mod(elem(a), elem(b)).into();
                    let dif: usize = F::sub_mod(elem(a), elem(b)).into();
                    assert_eq!(sum % modulus, (a + b) % modulus, "{a} + {b}");
                    assert_eq!(dif % modulus, (a + modulus - b) % modulus, "{a} - {b}");
                }
            }
        }

        check::<Gf8>(0..ORDER);
        check::<Gf16>([0, 1, 2, 255, 256, 32767, 32768, 65533, 65534, 65535].into_iter());
    }

    #[test]
    fn fwht_matches_naive_implementation() {
        fn check<F: Field>()
        where
            F::Elem: TryFrom<usize> + Into<usize>,
        {
            let mut rng = StdRng::seed_from_u64(0);
            let modulus: usize = F::MODULUS.into();
            let order = F::ORDER;
            let truncations = [0, 1, 2, 3, 4, 5, 64, 127, 128, 129];
            let truncations = truncations.into_iter().chain(order - 4..=order);

            for mtrunc in truncations {
                // only the first mtrunc elements are non-zero
                let mut expected = vec![0; order];
                for x in &mut expected[..mtrunc] {
                    *x = rng.random_range(0..order);
                }
                let mut data: Vec<_> = expected
                    .iter()
                    .map(|&x| F::Elem::try_from(x).ok().unwrap())
                    .collect();

                let mut dist = 1;
                while dist < order {
                    for start in (0..order).step_by(2 * dist) {
                        for i in start..start + dist {
                            let (a, b) = (expected[i], expected[i + dist]);
                            expected[i] = (a + b) % modulus;
                            expected[i + dist] = (a + modulus - b % modulus) % modulus;
                        }
                    }
                    dist *= 2;
                }

                fwht::<F>(&mut data, mtrunc);

                let data: Vec<usize> = data.into_iter().map(|x| x.into() % modulus).collect();
                assert!(data == expected, "fwht truncated to {mtrunc}");
            }
        }

        check::<Gf8>();
        check::<Gf16>();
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
        let mut slices: Vec<&mut [u8]> = flat.chunks_exact_mut(64).collect();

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

    /// Errors are expected, panics are bugs.
    #[proptest]
    fn arbitrary_input_never_panics(
        #[strategy(0usize..=300)] total_shards: usize,
        #[strategy(0usize..=300)] data_shards: usize,
        #[strategy(sample::select(vec![0usize, 1, 63, 64, 128]))] shard_size: usize,
        #[strategy(option::of((0usize..300, sample::select(vec![0usize, 1, 64, 128]))))]
        odd_shard: Option<(usize, usize)>,
        #[strategy(collection::vec(0usize..300, 0..150))] missing: Vec<usize>,
        gf16: bool,
        seed: u64,
    ) {
        check_never_panics(
            total_shards,
            data_shards,
            shard_size,
            odd_shard,
            missing,
            gf16,
            seed,
        );
    }

    /// Large amounts of shards, valid apart from the overflow, as invalid input
    /// is covered by `arbitrary_input_never_panics`.
    #[proptest(cases = 16)]
    fn arbitrary_input_never_panics_large(
        #[strategy(1..gf16::ORDER)] data_shards: usize,
        #[strategy(1..=gf16::ORDER - #data_shards)] parity_shards: usize,
        #[strategy(sample::select(vec![64usize, 128]))] shard_size: usize,
        #[strategy(collection::vec(0..#data_shards + #parity_shards, 0..=#parity_shards))]
        missing: Vec<usize>,
        gf16: bool,
        seed: u64,
    ) {
        check_never_panics(
            data_shards + parity_shards,
            data_shards,
            shard_size,
            None,
            missing,
            gf16,
            seed,
        );
    }

    fn check_never_panics(
        total_shards: usize,
        data_shards: usize,
        shard_size: usize,
        odd_shard: Option<(usize, usize)>,
        missing: Vec<usize>,
        gf16: bool,
        seed: u64,
    ) {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut shards = random_shards(&mut rng, total_shards, shard_size);
        if let Some((idx, size)) = odd_shard.filter(|_| total_shards > 0) {
            shards[idx % total_shards] = vec![0; size];
        }

        let encoded = encode_as(&mut shards, data_shards, gf16);
        let expected = shards.clone();

        for idx in missing.into_iter().filter(|&idx| idx < total_shards) {
            shards[idx] = vec![];
        }
        let reconstructed = reconstruct_as(&mut shards, data_shards, gf16);

        if encoded.is_ok() && reconstructed.is_ok() {
            assert!(shards == expected, "roundtrip failed");
        }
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
                    encode_inner::<Gf8>(&mut shards_ref, data_shards, 64);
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
                    encode_inner::<Gf16>(&mut shards_ref, data_shards, 64);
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

    fn go_encode_as(shards: &mut [Vec<u8>], data_shards: usize, shard_size: usize, gf16: bool) {
        if gf16 {
            go_leopard::encode_gf16(shards, data_shards, shard_size).unwrap()
        } else {
            go_leopard::encode(shards, data_shards, shard_size).unwrap()
        }
    }

    /// Deterministic erasures of as many shards as can be lost: all the parity,
    /// the leading shards, the trailing data (wrapping around to the trailing parity
    /// if there is more parity than data) and shards spread evenly.
    fn erasure_patterns(data_shards: usize, parity_shards: usize) -> [Vec<usize>; 4] {
        let total_shards = data_shards + parity_shards;
        [
            (data_shards..total_shards).collect(),
            (0..parity_shards).collect(),
            (0..parity_shards)
                .map(|i| (data_shards + total_shards - parity_shards + i) % total_shards)
                .collect(),
            (0..parity_shards)
                .map(|i| i * total_shards / parity_shards)
                .collect(),
        ]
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

    fn xor(a: &[u8], b: &[u8]) -> Vec<u8> {
        a.iter().zip(b).map(|(a, b)| a ^ b).collect()
    }
}
