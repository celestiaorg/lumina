# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Raised the minimum supported Rust version to 1.89 for leopard-codec 0.4.1.

## [1.5.0](https://github.com/celestiaorg/lumina/compare/celestia-client-v1.3.0...celestia-client-v1.5.0) - 2026-12-17

### Added

- *(fibre)* [**breaking**] make rustls crypto provider selectable on native ([#1155](https://github.com/celestiaorg/lumina/pull/1155))

### Other

- *(release)* allow releasing main as v1.5.0 ([#1217](https://github.com/celestiaorg/lumina/pull/1217))
- *(client)* fix delegation and devnet port flakes ([#1211](https://github.com/celestiaorg/lumina/pull/1211))
- [**breaking**] remove bad encoding fraud proof support ([#1154](https://github.com/celestiaorg/lumina/pull/1154))
- *(client)* profile blob submission allocations ([#990](https://github.com/celestiaorg/lumina/pull/990))

### ⚠️ Breaking changes

This is a minor release, but it has these breaking changes. Check them before you upgrade.

- Bad encoding fraud proof support is removed ([#1154](https://github.com/celestiaorg/lumina/pull/1154)). celestia-node does not use fraud proofs anymore. Removed: `Client::fraud()`, `api::FraudApi` and the `api::fraud` module.
- `ErrorCode` from `celestia-types` has new variants, and `TryFrom<u32>` is replaced by `ErrorCode::from_abci` ([#1147](https://github.com/celestiaorg/lumina/pull/1147), [#1156](https://github.com/celestiaorg/lumina/pull/1156)). Code that matches on `TxResponse::code` without a wildcard arm must add one. See the `celestia-types` changelog.

## [1.3.0](https://github.com/celestiaorg/lumina/compare/celestia-client-v1.2.0...celestia-client-v1.3.0) - 2026-10-05

### Added

- *(client)* Add connection timeout support for gRPC client ([#1116](https://github.com/celestiaorg/lumina/pull/1116))

### Other

- *(client)* unflaky rpc-timeout test ([#1104](https://github.com/celestiaorg/lumina/pull/1104))

## [1.2.0](https://github.com/celestiaorg/lumina/compare/celestia-client-v1.2.0-rc.1...celestia-client-v1.2.0) - 2026-09-28

### Other

- *(types,rpc)* more test cases for share v2 and fibre ([#1086](https://github.com/celestiaorg/lumina/pull/1086))

## [1.2.0-rc.1](https://github.com/celestiaorg/lumina/compare/celestia-client-v1.1.0-rc.1...celestia-client-v1.2.0-rc.1) - 2026-09-24

### Added

- *(fibre)* Add TLS support ([#996](https://github.com/celestiaorg/lumina/pull/996))

### Other

- *(fibre)* enable fibre local devnet ([#1081](https://github.com/celestiaorg/lumina/pull/1081))
- *(fibre)* reduce string interpolation on error origination sites ([#1028](https://github.com/celestiaorg/lumina/pull/1028))
- *(fibre)* [**breaking**] split blob lifecycle states ([#1011](https://github.com/celestiaorg/lumina/pull/1011))
- *(fibre)* use more existing types instead of bytes and strings ([#985](https://github.com/celestiaorg/lumina/pull/985))

### Changed

- [**breaking**] change Fibre uploads to accept `EncodedFibreBlob` and make downloaded `FibreBlob` data always present

## [1.1.0-rc.1](https://github.com/celestiaorg/lumina/compare/celestia-client-v1.0.0...celestia-client-v1.1.0-rc.1) - 2026-06-24

### Added

- share one failover engine across RPC and gRPC clients ([#977](https://github.com/celestiaorg/lumina/pull/977))
- *(client)* expose get_tx on StateApi for reading submitted transactions ([#974](https://github.com/celestiaorg/lumina/pull/974))
- add fibre download client and lumina client integration ([#971](https://github.com/celestiaorg/lumina/pull/971))

### Other

- Add support for connect timeout ([#975](https://github.com/celestiaorg/lumina/pull/975))

## [1.0.0-rc.3](https://github.com/celestiaorg/lumina/compare/celestia-client-v1.0.0-rc.2...celestia-client-v1.0.0-rc.3) - 2026-03-19

### Added

- [**breaking**] remove app version ([#940](https://github.com/celestiaorg/lumina/pull/940))

## [1.0.0-rc.2](https://github.com/celestiaorg/lumina/compare/celestia-client-v0.5.0...celestia-client-v1.0.0-rc.2) - 2026-02-25

### Added

- simplified/unified release process ([#928](https://github.com/celestiaorg/lumina/pull/928))
- *(rpc)* [**breaking**] add server trait to rpc crate ([#890](https://github.com/celestiaorg/lumina/pull/890))
- tx client v2 ([#873](https://github.com/celestiaorg/lumina/pull/873))

## [0.5.0](https://github.com/celestiaorg/lumina/compare/celestia-client-v0.4.1...celestia-client-v0.5.0) - 2026-01-27

### Added

- *(grpc)* [**breaking**] add per-endpoint configuration for metadata and timeouts ([#875](https://github.com/celestiaorg/lumina/pull/875))

### Fixed

- update npm repo ([#880](https://github.com/celestiaorg/lumina/pull/880))

## [0.4.1](https://github.com/eigerco/lumina/compare/celestia-client-v0.4.0...celestia-client-v0.4.1) - 2026-01-08

### Fixed

- *(client)* Fix CI errors, adding all possible error codes ([#866](https://github.com/eigerco/lumina/pull/866))

## [0.4.0](https://github.com/eigerco/lumina/compare/celestia-client-v0.3.0...celestia-client-v0.4.0) - 2026-01-05

### Added

- *(rpc,grpc,client)* [**breaking**] Add request, connection timeouts for gRPC, jRPC, celestia-client ([#819](https://github.com/eigerco/lumina/pull/819))
- *(proto,types,node)* [**breaking**] Implement shrex data availability protocol ([#857](https://github.com/eigerco/lumina/pull/857))
- *(client,rpc)* [**breaking**] don't require headers for share rpc calls ([#848](https://github.com/eigerco/lumina/pull/848))
- *(types,grpc)* [**breaking**] switch from Height to u64, infallible app_version() ([#846](https://github.com/eigerco/lumina/pull/846))
- *(grpc)* use multiple endpoints, fallback in case of errors ([#836](https://github.com/eigerco/lumina/pull/836))

### Other

- adds AppVersion()::latest() in doc-comments ([#855](https://github.com/eigerco/lumina/pull/855))

## [0.3.0](https://github.com/eigerco/lumina/compare/celestia-client-v0.2.0...celestia-client-v0.3.0) - 2025-11-19

### Added

- *(client,rpc)* [**breaking**] support auth in wasm rpc client ([#780](https://github.com/eigerco/lumina/pull/780))
- *(client,grpc)* [**breaking**] expose more tls config options, error if tls is not supported ([#796](https://github.com/eigerco/lumina/pull/796))
- *(grpc)* resigning and resubmission of transactions ([#768](https://github.com/eigerco/lumina/pull/768))

### Fixed

- *(client)* [**breaking**] use AsyncGrpcCall also in BlobApi::submit ([#760](https://github.com/eigerco/lumina/pull/760))

### Other

- [**breaking**] Migrate to Rust 2024 ([#773](https://github.com/eigerco/lumina/pull/773))

## [0.2.0](https://github.com/eigerco/lumina/compare/celestia-client-v0.1.2...celestia-client-v0.2.0) - 2025-09-25

### Added

- *(grpc)* [**breaking**] Add support for attaching metadata to requests ([#748](https://github.com/eigerco/lumina/pull/748))
- [**breaking**] unify and upgrade dependencies, add explicit msrv ([#742](https://github.com/eigerco/lumina/pull/742))
- *(grpc,client)* Allow creating celestia-client with read-only grpc ([#755](https://github.com/eigerco/lumina/pull/755))
- *(grpc)* [**breaking**] Merge TxClient and GrpcClient, add builder ([#712](https://github.com/eigerco/lumina/pull/712))
- *(types)* [**breaking**] singular `Blob::new` constructor ([#719](https://github.com/eigerco/lumina/pull/719))

## [0.1.2](https://github.com/eigerco/lumina/compare/celestia-client-v0.1.1...celestia-client-v0.1.2) - 2025-09-08

### Added

- *(client,grpc)* make sure all returned futures are Send ([#729](https://github.com/eigerco/lumina/pull/729))

### Other

- *(client,grpc,types)* Make all the celestia-client types types Serialisable ([#734](https://github.com/eigerco/lumina/pull/734))

## [0.1.1](https://github.com/eigerco/lumina/compare/celestia-client-v0.1.0...celestia-client-v0.1.1) - 2025-08-19

### Other

- updated the following local packages: celestia-proto, celestia-types, celestia-types, celestia-rpc, celestia-rpc, celestia-grpc, celestia-grpc

## [0.1.0](https://github.com/eigerco/lumina/releases/tag/celestia-client-v0.1.0) - 2025-08-13

### Added

- *(proto,types,rpc)* [**breaking**] upgrade to celestia-node v0.25 ([#720](https://github.com/eigerco/lumina/pull/720))
- [**breaking**] Implement `celestia-client` crate ([#682](https://github.com/eigerco/lumina/pull/682))
