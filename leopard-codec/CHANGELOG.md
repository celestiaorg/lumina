# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Raised the minimum supported Rust version to 1.89 for leopard-codec 0.4.1.

## [0.4.1](https://github.com/celestiaorg/leopard-codec/compare/leopard-codec-v0.4.0...leopard-codec-v0.4.1) - 2026-12-11

### Other

- request reviews from Vlad and Nina and align code owners with lumina ([#49](https://github.com/celestiaorg/leopard-codec/pull/49))

## [0.4.0](https://github.com/celestiaorg/leopard-codec/compare/leopard-codec-v0.3.0...leopard-codec-v0.4.0) - 2026-12-10

### Fixed

- fix fuzz job ([#42](https://github.com/celestiaorg/leopard-codec/pull/42))
- [**breaking**] allow more parity than data shards, add forced 16-bit API and tests ([#22](https://github.com/celestiaorg/leopard-codec/pull/22))

### Other

- run fuzz clippy without --locked ([#47](https://github.com/celestiaorg/leopard-codec/pull/47))
- fused 4-way butterflies for avx2 and gfni ([#45](https://github.com/celestiaorg/leopard-codec/pull/45))
- encode and reconstruct large shards in chunks of columns ([#44](https://github.com/celestiaorg/leopard-codec/pull/44))
- 8-bit field multipliers from a static table ([#41](https://github.com/celestiaorg/leopard-codec/pull/41))
- neon 8-bit field kernels for aarch64 ([#37](https://github.com/celestiaorg/leopard-codec/pull/37))
- reuse thread-local work buffers up to 1 MiB ([#36](https://github.com/celestiaorg/leopard-codec/pull/36))
- avx2 and gfni kernels for x86_64 ([#35](https://github.com/celestiaorg/leopard-codec/pull/35))
- fused 8-bit field butterflies, smaller encode work buffer ([#34](https://github.com/celestiaorg/leopard-codec/pull/34))
- skip decoder work that can't change the result ([#33](https://github.com/celestiaorg/leopard-codec/pull/33))
- faster scalar multiplication kernels for the 8-bit field ([#32](https://github.com/celestiaorg/leopard-codec/pull/32))
- compute the 16-bit field with reed-solomon-simd ([#39](https://github.com/celestiaorg/leopard-codec/pull/39))
- add single-metric campaign benchmark and lumina share shapes test ([#30](https://github.com/celestiaorg/leopard-codec/pull/30))
- add benchmarks against reed-solomon-simd and Go klauspost ([#29](https://github.com/celestiaorg/leopard-codec/pull/29))
- use a static license badge in README ([#43](https://github.com/celestiaorg/leopard-codec/pull/43))
- add coverage job uploading to codecov and README badges ([#28](https://github.com/celestiaorg/leopard-codec/pull/28))
- differential testing of encode and reconstruct against Go ([#21](https://github.com/celestiaorg/leopard-codec/pull/21))

## [0.3.0](https://github.com/celestiaorg/leopard-codec/compare/leopard-codec-v0.2.0...leopard-codec-v0.3.0) - 2026-12-03

### Added

- [**breaking**] support more than 256 shards with the 16-bit field ([#18](https://github.com/celestiaorg/leopard-codec/pull/18))

### Fixed

- [**breaking**] validate shard amounts in encode and reconstruct ([#16](https://github.com/celestiaorg/leopard-codec/pull/16))

### Other

- use the default GITHUB_TOKEN instead of a PAT for release-plz ([#26](https://github.com/celestiaorg/leopard-codec/pull/26))
- add CODEOWNERS ([#25](https://github.com/celestiaorg/leopard-codec/pull/25))
- use crates.io trusted publishing ([#24](https://github.com/celestiaorg/leopard-codec/pull/24))
- *(deps)* bump rand ([#15](https://github.com/celestiaorg/leopard-codec/pull/15))
- limit GITHUB_TOKEN permissions in CI workflow ([#20](https://github.com/celestiaorg/leopard-codec/pull/20))
- disable default features for deps ([#14](https://github.com/celestiaorg/leopard-codec/pull/14))
- pin rust toolchain and fix clippy ([#17](https://github.com/celestiaorg/leopard-codec/pull/17))

## [0.2.0](https://github.com/celestiaorg/leopard-codec/compare/leopard-codec-v0.1.0...leopard-codec-v0.2.0) - 2025-09-09

### Added

- [**breaking**] add msrv, update deps and ci, remove lazy-static ([#12](https://github.com/celestiaorg/leopard-codec/pull/12))

### Other

- Update README.md ([#10](https://github.com/celestiaorg/leopard-codec/pull/10))

## [0.1.0](https://github.com/celestiaorg/leopard-codec/releases/tag/leopard-codec-v0.1.0) - 2024-04-15

### Added
- [**breaking**] implement reconstruct for leopard ffe8 ([#5](https://github.com/celestiaorg/leopard-codec/pull/5))
- leopard8 log and exp lookup tables

### Fixed
- [**breaking**] ensure encoding is compatible with Go's klauspost/reedsolomon ([#4](https://github.com/celestiaorg/leopard-codec/pull/4))

### Other
- *(ci)* add the release-plz workflow ([#7](https://github.com/celestiaorg/leopard-codec/pull/7))
- remove Leopard struct and replace it with standalone function ([#3](https://github.com/celestiaorg/leopard-codec/pull/3))
- add the basic CI configuration ([#2](https://github.com/celestiaorg/leopard-codec/pull/2))
- remove explicit handling of alignment ([#1](https://github.com/celestiaorg/leopard-codec/pull/1))
- rename to leopard-codec
- working ffe8 encoding
- wip
- move luts to separate file
- all lookup tables working
- add mul8 lookup table
