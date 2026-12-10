# Leopard codec

[![CI](https://github.com/celestiaorg/leopard-codec/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/celestiaorg/leopard-codec/actions/workflows/ci.yml?query=branch%3Amain)
[![Crates.io](https://img.shields.io/crates/v/leopard-codec.svg)](https://crates.io/crates/leopard-codec)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)
[![Coverage](https://codecov.io/gh/celestiaorg/leopard-codec/branch/main/graph/badge.svg)](https://codecov.io/gh/celestiaorg/leopard-codec)

This is a Rust rewrite of a Go `O(n*log n)` implementation of Reed-Solomon codes,
ported from the [klauspost/reedsolomon](https://github.com/klauspost/reedsolomon),
which is a port of the C++ library [catid/leopard](https://github.com/catid/leopard).


The original implementation is based on the paper:

S.-J. Lin, T. Y. Al-Naffouri, Y. S. Han, and W.-H. Chung,

"Novel Polynomial Basis with Fast Fourier Transform and Its Application to Reed-Solomon Erasure Codes"

IEEE Trans. on Information Theory, pp. 6284-6299, November, 2016.

## Features support

The leopard algorithm uses either 8-bit or 16-bit Galois fields with Cantor basis.
The 8-bit implementation is used with up to 256 total shards and the 16-bit one when more
shards are needed (up to 65536), the same way as in the `klauspost/reedsolomon`
with `WithLeopardGF(true)`.
`Leopard<Gf8>` and `Leopard<Gf16>` always use the given one, `Leopard<Gf16>` being the same as `WithLeopardGF16(true)`.

- [x] Encoding parity shards using 8-bit leopard algorithm
- [x] Reconstructing shards using 8-bit leopard algorithm
- [x] Encoding parity shards using 16-bit leopard algorithm
- [x] Reconstructing shards using 16-bit leopard algorithm

## Performance

The 16-bit field is computed with [reed-solomon-simd](https://crates.io/crates/reed-solomon-simd),
which picks SSSE3, AVX2 or NEON at runtime when the CPU has them.

For the 8-bit field, on x86_64, the field multiplications use AVX2, or GFNI with AVX2, when
the CPU has them, detected at runtime. On aarch64 they use NEON, which every aarch64 CPU has.
Elsewhere, and on x86_64 CPUs without AVX2, they are written without table lookups so that
the compiler vectorizes them, which makes the speed depend on the vector instructions enabled
at compile time. On wasm32, enable SIMD with `-C target-feature=+simd128`. Without it the
multiplications are scalar and more than 10 times slower.

## Testing

The tests compare the results with the ones of `klauspost/reedsolomon`, so Go is needed to run them.

```sh
cargo test
```

To test the portable multiplications on a CPU with AVX2 or NEON, turn the SIMD ones off:

```sh
RUSTFLAGS='--cfg leopard_no_simd' cargo test
```

The same comparison on arbitrary input can be fuzzed with [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz). The Go runtime and the sanitizer keep a lot of memory around, so the default limit of libFuzzer needs to be raised.

```sh
cargo +nightly fuzz run differential -- -rss_limit_mb=4096
```

## Contributing

We welcome contributions! Please fork the repository and submit a pull request.

## License

Leopard codec is licensed under the Apache 2.0 License. See the [LICENSE](./LICENSE) file for more details.
