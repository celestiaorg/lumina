# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
