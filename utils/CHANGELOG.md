# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0](https://github.com/celestiaorg/lumina/compare/lumina-utils-v1.3.1...lumina-utils-v1.4.0) - 2026-12-17

### Added

- Add `failover::record_failed_request` to attach request details to failover warnings ([#1214](https://github.com/celestiaorg/lumina/pull/1214))

## [1.3.1](https://github.com/celestiaorg/lumina/compare/lumina-utils-v1.3.0...lumina-utils-v1.3.1) - 2026-12-02

### Other

- Updated internal dependencies to 1.3.1

## [1.3.0](https://github.com/celestiaorg/lumina/compare/lumina-utils-v1.2.0...lumina-utils-v1.3.0) - 2026-10-05

### Other

- update libp2p ([#1091](https://github.com/celestiaorg/lumina/pull/1091))

## [1.1.0-rc.1](https://github.com/celestiaorg/lumina/compare/lumina-utils-v1.0.0...lumina-utils-v1.1.0-rc.1) - 2026-06-24

### Added

- share one failover engine across RPC and gRPC clients ([#977](https://github.com/celestiaorg/lumina/pull/977))
- add CondSend trait and update rsema1d codec API ([#955](https://github.com/celestiaorg/lumina/pull/955))

## [1.0.0-rc.2](https://github.com/celestiaorg/lumina/compare/lumina-utils-v0.5.2...lumina-utils-v1.0.0-rc.2) - 2026-02-25

### Added

- simplified/unified release process ([#928](https://github.com/celestiaorg/lumina/pull/928))

## [0.5.2](https://github.com/celestiaorg/lumina/compare/lumina-utils-v0.5.1...lumina-utils-v0.5.2) - 2026-01-27

### Fixed

- update npm repo ([#880](https://github.com/celestiaorg/lumina/pull/880))

## [0.5.1](https://github.com/eigerco/lumina/compare/lumina-utils-v0.5.0...lumina-utils-v0.5.1) - 2026-01-05

### Other

- *(utils)* relax interval assertions slightly ([#821](https://github.com/eigerco/lumina/pull/821))

## [0.5.0](https://github.com/eigerco/lumina/compare/lumina-utils-v0.4.0...lumina-utils-v0.5.0) - 2025-11-19

### Added

- *(utils)* [**breaking**] Make `Interval::new` sync constructor ([#799](https://github.com/eigerco/lumina/pull/799))
- *(client,grpc)* [**breaking**] expose more tls config options, error if tls is not supported ([#796](https://github.com/eigerco/lumina/pull/796))

### Other

- [**breaking**] Migrate to Rust 2024 ([#773](https://github.com/eigerco/lumina/pull/773))

## [0.4.0](https://github.com/eigerco/lumina/compare/lumina-utils-v0.3.0...lumina-utils-v0.4.0) - 2025-09-25

### Added

- [**breaking**] unify and upgrade dependencies, add explicit msrv ([#742](https://github.com/eigerco/lumina/pull/742))
- *(grpc)* [**breaking**] Merge TxClient and GrpcClient, add builder ([#712](https://github.com/eigerco/lumina/pull/712))

## [0.3.0](https://github.com/eigerco/lumina/compare/lumina-utils-v0.2.0...lumina-utils-v0.3.0) - 2025-07-29

### Added

- *(grpc,types,node)* [**breaking**] Wasm grpc client ([#654](https://github.com/eigerco/lumina/pull/654))

## [0.2.0](https://github.com/eigerco/lumina/compare/lumina-utils-v0.1.0...lumina-utils-v0.2.0) - 2025-05-26

### Fixed

- *(utils)* [**breaking**] Fix `timeout` when duration is more than 24.9 days ([#617](https://github.com/eigerco/lumina/pull/617))

## [0.1.0](https://github.com/eigerco/lumina/releases/tag/lumina-utils-v0.1.0) - 2025-04-02

### Added

- lumina-utils crate ([#564](https://github.com/eigerco/lumina/pull/564))
