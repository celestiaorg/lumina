# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Raised the minimum supported Rust version to 1.89 for leopard-codec 0.4.1.

## [1.5.0](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v1.3.0...celestia-grpc-v1.5.0) - 2026-12-17

### Added

- *(rpc,grpc)* send the crate version in the User-Agent ([#1220](https://github.com/celestiaorg/lumina/pull/1220))
- *(fibre)* [**breaking**] make rustls crypto provider selectable on native ([#1155](https://github.com/celestiaorg/lumina/pull/1155))

### Fixed

- *(grpc)* open a new HTTP/2 connection after a request timeout ([#1180](https://github.com/celestiaorg/lumina/pull/1180))
- *(types)* [**breaking**] decode tx error codes by codespace ([#1156](https://github.com/celestiaorg/lumina/pull/1156))

### Other

- *(deps)* resolve open security advisories ([#1172](https://github.com/celestiaorg/lumina/pull/1172))
- *(grpc)* right-size broadcast encoding buffers ([#983](https://github.com/celestiaorg/lumina/pull/983))

## [1.3.0](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v1.2.0...celestia-grpc-v1.3.0) - 2026-10-05

### Other

- further reduce dependency duplicates ([#1113](https://github.com/celestiaorg/lumina/pull/1113))
- update libp2p ([#1091](https://github.com/celestiaorg/lumina/pull/1091))
- more `workspace = true` to avoid accindetal duplicates ([#1109](https://github.com/celestiaorg/lumina/pull/1109))

## [1.2.0](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v1.2.0-rc.1...celestia-grpc-v1.2.0) - 2026-09-28

### Other

- *(types,rpc)* more test cases for share v2 and fibre ([#1086](https://github.com/celestiaorg/lumina/pull/1086))
- *(proto)* update protobuf definitions ([#1085](https://github.com/celestiaorg/lumina/pull/1085))

## [1.2.0-rc.1](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v1.1.0-rc.1...celestia-grpc-v1.2.0-rc.1) - 2026-09-24

### Added

- *(grpc)* expose transaction event queries ([#1050](https://github.com/celestiaorg/lumina/pull/1050))
- *(fibre)* Add TLS support ([#996](https://github.com/celestiaorg/lumina/pull/996))

### Fixed

- *(fibre)* coalesce historical validator set queries ([#1063](https://github.com/celestiaorg/lumina/pull/1063))

### Other

- *(grpc)* wait for the node to catch up before querying a confirmed tx ([#1018](https://github.com/celestiaorg/lumina/pull/1018))
- *(fibre)* use more existing types instead of bytes and strings ([#985](https://github.com/celestiaorg/lumina/pull/985))

## [1.1.0-rc.1](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v1.0.0...celestia-grpc-v1.1.0-rc.1) - 2026-06-24

### Added

- share one failover engine across RPC and gRPC clients ([#977](https://github.com/celestiaorg/lumina/pull/977))
- add multi-account TX service and refactor tx client ([#963](https://github.com/celestiaorg/lumina/pull/963))
- add fibre crate with domain types ([#959](https://github.com/celestiaorg/lumina/pull/959))
- add fibre gRPC service client and account signer ([#958](https://github.com/celestiaorg/lumina/pull/958))

### Other

- Add support for connect timeout ([#975](https://github.com/celestiaorg/lumina/pull/975))

## [1.0.0-rc.3](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v1.0.0-rc.2...celestia-grpc-v1.0.0-rc.3) - 2026-03-19

### Added

- [**breaking**] remove app version ([#940](https://github.com/celestiaorg/lumina/pull/940))

## [1.0.0-rc.2](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v0.12.0...celestia-grpc-v1.0.0-rc.2) - 2026-02-25

### Added

- simplified/unified release process ([#928](https://github.com/celestiaorg/lumina/pull/928))
- add javascript in browser test suite ([#882](https://github.com/celestiaorg/lumina/pull/882))
- tx client v2 ([#873](https://github.com/celestiaorg/lumina/pull/873))

## [0.12.0](https://github.com/celestiaorg/lumina/compare/celestia-grpc-v0.11.0...celestia-grpc-v0.12.0) - 2026-01-27

### Added

- *(grpc)* [**breaking**] add per-endpoint configuration for metadata and timeouts ([#875](https://github.com/celestiaorg/lumina/pull/875))

### Fixed

- update npm repo ([#880](https://github.com/celestiaorg/lumina/pull/880))

## [0.11.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.10.0...celestia-grpc-v0.11.0) - 2026-01-08

### Added

- implement custom confirm interval ([#865](https://github.com/eigerco/lumina/pull/865))

### Fixed

- *(client)* Fix CI errors, adding all possible error codes ([#866](https://github.com/eigerco/lumina/pull/866))

## [0.10.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.9.0...celestia-grpc-v0.10.0) - 2026-01-05

### Added

- *(rpc,grpc,client)* [**breaking**] Add request, connection timeouts for gRPC, jRPC, celestia-client ([#819](https://github.com/eigerco/lumina/pull/819))
- *(types,grpc)* [**breaking**] switch from Height to u64, infallible app_version() ([#846](https://github.com/eigerco/lumina/pull/846))
- *(grpc)* Split submission and confirmation ([#843](https://github.com/eigerco/lumina/pull/843))
- *(grpc)* AsyncGrpcCall: Send ([#844](https://github.com/eigerco/lumina/pull/844))
- *(grpc)* use multiple endpoints, fallback in case of errors ([#836](https://github.com/eigerco/lumina/pull/836))

### Other

- adds AppVersion()::latest() in doc-comments ([#855](https://github.com/eigerco/lumina/pull/855))
- *(grpc)* fix flaky submit_and_get_tx test ([#822](https://github.com/eigerco/lumina/pull/822))
- bump celestia-node to 0.28.2; celestia-app to 6.2.5 ([#808](https://github.com/eigerco/lumina/pull/808))

## [0.9.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.8.0...celestia-grpc-v0.9.0) - 2025-11-19

### Added

- *(client,rpc)* [**breaking**] support auth in wasm rpc client ([#780](https://github.com/eigerco/lumina/pull/780))
- *(utils)* [**breaking**] Make `Interval::new` sync constructor ([#799](https://github.com/eigerco/lumina/pull/799))
- *(client,grpc)* [**breaking**] expose more tls config options, error if tls is not supported ([#796](https://github.com/eigerco/lumina/pull/796))
- *(grpc)* resigning and resubmission of transactions ([#768](https://github.com/eigerco/lumina/pull/768))

### Fixed

- *(types,grpc)* [**breaking**] Address::from_account_verifying_key spelling #764

### Other

- [**breaking**] Migrate to Rust 2024 ([#773](https://github.com/eigerco/lumina/pull/773))

## [0.8.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.7.0...celestia-grpc-v0.8.0) - 2025-09-25

### Added

- *(grpc)* [**breaking**] Add support for attaching metadata to requests ([#748](https://github.com/eigerco/lumina/pull/748))
- [**breaking**] unify and upgrade dependencies, add explicit msrv ([#742](https://github.com/eigerco/lumina/pull/742))
- *(grpc,client)* Allow creating celestia-client with read-only grpc ([#755](https://github.com/eigerco/lumina/pull/755))
- *(grpc)* [**breaking**] Merge TxClient and GrpcClient, add builder ([#712](https://github.com/eigerco/lumina/pull/712))
- *(types)* [**breaking**] singular `Blob::new` constructor ([#719](https://github.com/eigerco/lumina/pull/719))

### Other

- *(grpc)* remove patch version of dyn-clone ([#749](https://github.com/eigerco/lumina/pull/749))

## [0.7.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.6.1...celestia-grpc-v0.7.0) - 2025-09-08

### Added

- *(types)* [**breaking**] Add support for app v6 ([#733](https://github.com/eigerco/lumina/pull/733))
- *(grpc)* remove retries on insufficient fee and gas multiplier ([#731](https://github.com/eigerco/lumina/pull/731))
- *(grpc)* [**breaking**] expose whole node config instead just gas price ([#732](https://github.com/eigerco/lumina/pull/732))
- *(client,grpc)* make sure all returned futures are Send ([#729](https://github.com/eigerco/lumina/pull/729))

### Other

- *(client,grpc,types)* Make all the celestia-client types types Serialisable ([#734](https://github.com/eigerco/lumina/pull/734))

## [0.6.1](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.6.0...celestia-grpc-v0.6.1) - 2025-08-19

### Other

- updated the following local packages: celestia-proto, celestia-types, celestia-rpc, celestia-rpc

## [0.6.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.5.0...celestia-grpc-v0.6.0) - 2025-08-13

### Added

- *(proto,types,rpc)* [**breaking**] upgrade to celestia-node v0.25 ([#720](https://github.com/eigerco/lumina/pull/720))
- *(proto,types)* [**breaking**] Update protos and switch to tendermint v0.38 ([#707](https://github.com/eigerco/lumina/pull/707))
- [**breaking**] Implement `celestia-client` crate ([#682](https://github.com/eigerco/lumina/pull/682))

## [0.5.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.4.1...celestia-grpc-v0.5.0) - 2025-07-29

### Added

- *(grpc)* [**breaking**] Expose entire GrpcClient API plus required type changes  ([#655](https://github.com/eigerco/lumina/pull/655))
- *(grpc)* [**breaking**] Add support for Gas Estimation Service ([#680](https://github.com/eigerco/lumina/pull/680))
- *(grpc)* [**breaking**] Trustless balance queries ([#677](https://github.com/eigerco/lumina/pull/677))
- *(grpc,types,node)* [**breaking**] Wasm grpc client ([#654](https://github.com/eigerco/lumina/pull/654))
- *(grpc)* Streamline TxClient creation API, add docs with example ([#673](https://github.com/eigerco/lumina/pull/673))

## [0.4.1](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.4.0...celestia-grpc-v0.4.1) - 2025-07-02

### Other

- updated the following local packages: celestia-types

## [0.4.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.3.1...celestia-grpc-v0.4.0) - 2025-06-20

### Added

- *(grpc)* [**breaking**] add memo field to TxConfig ([#659](https://github.com/eigerco/lumina/pull/659))

## [0.3.1](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.3.0...celestia-grpc-v0.3.1) - 2025-06-09

### Added

- *(node-uniffi)* Add grpc types and client for uniffi ([#627](https://github.com/eigerco/lumina/pull/627))

## [0.3.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.2.2...celestia-grpc-v0.3.0) - 2025-05-26

### Added

- *(grpc)* expose DocSigner and IntoAny ([#604](https://github.com/eigerco/lumina/pull/604))

### Other

- *(rpc,node)* [**breaking**] Fix clippy issues ([#626](https://github.com/eigerco/lumina/pull/626))

## [0.2.2](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.2.1...celestia-grpc-v0.2.2) - 2025-04-02

### Added

- lumina-utils crate ([#564](https://github.com/eigerco/lumina/pull/564))
- *(ci)* allow other node types than bridge ([#562](https://github.com/eigerco/lumina/pull/562))

## [0.2.1](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.2.0...celestia-grpc-v0.2.1) - 2025-02-24

### Other

- updated the following local packages: celestia-types

## [0.2.0](https://github.com/eigerco/lumina/compare/celestia-grpc-v0.1.0...celestia-grpc-v0.2.0) - 2025-01-28

### Added

- *(grpc,node-wasm)* add javascript bindings for tx client (#510)
- *(grpc)* [**breaking**] add wasm support and transaction client (#474)

### Other

- *(ci)* migrate toolchain action, parallelize (#503)
- *(grpc)* Increase sleep before blob submission validation to reduce test flakyness (#481)

## [0.1.0](https://github.com/eigerco/lumina/releases/tag/celestia-grpc-v0.1.0) - 2024-12-02

### Added

- *(proto,types,rpc)* [**breaking**] celestia node v0.20.4 upgrade ([#469](https://github.com/eigerco/lumina/pull/469))
- *(grpc, types, proto)* [**breaking**] Add tonic gRPC ([#454](https://github.com/eigerco/lumina/pull/454))

### Other

- *(proto,types,node,grpc)* [**breaking**] Use `tendermint-rs` instead of `celestia-tendermint-rs` fork ([#463](https://github.com/eigerco/lumina/pull/463))
