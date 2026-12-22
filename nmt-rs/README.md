[![Crates.io](https://img.shields.io/crates/v/nmt-rs.svg)](https://crates.io/crates/nmt-rs)
[![docs.rs](https://img.shields.io/docsrs/nmt-rs)](https://docs.rs/nmt-rs)
[![License](https://img.shields.io/crates/l/nmt-rs.svg)](https://github.com/celestiaorg/lumina/tree/main/nmt-rs#license)
[![CI](https://github.com/celestiaorg/lumina/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/celestiaorg/lumina/actions/workflows/ci.yml)

# NMT

An implementation of a namespaced merkle tree in Rust.

## Used by

- [Lumina](https://github.com/celestiaorg/lumina): Rust implementation of a Celestia node (`celestia-types`, `celestia-rpc`)
- [Sovereign SDK](https://github.com/Sovereign-Labs/sovereign-sdk): framework for building rollups

## Functionality

- [x] Compute merkle root  

- [x] Create index-based range proofs  

- [x] Verify index-based range proofs

- [x] Create namespace range proofs

- [x] Verify namespace range proofs

- [x] Narrow namespace range proofs: supply part of the range to generate a proof for the remaining sub-range

## Benchmarks

Benchmarks use [Criterion](https://github.com/bheisler/criterion.rs) and cover tree construction,
namespace proof generation, and proof verification/narrowing:

```sh
cargo bench                       # run everything
cargo bench -- nmt/verify         # run benchmarks matching a filter
cargo bench --bench go_parity     # counterparts of the celestiaorg/nmt Go benchmarks
```

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this repository by you, as defined in the Apache-2.0 license, shall be
licensed as above, without any additional terms or conditions.
