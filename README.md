<div align="center">

# Lumina

<a href="https://github.com/celestiaorg/lumina/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://github.com/celestiaorg/lumina/actions/workflows/ci.yml/badge.svg?branch=main" alt="Build Status" /></a>

</div>

Rust implementation of Celestia's [data availability node](https://github.com/celestiaorg/celestia-node) able to run natively and in browser-based environments.

Supported features:
- Backward and forward synchronization of block headers within sampling window
- Header exchange (`header-ex`) client and server
- Listening for, verifying and redistributing extended headers on gossip protocol (`header-sub`)
- Backward and forward Data Availability Sampling
- Native and browser persistent storage
- Streaming events happening on the node
- Native and Wasm libraries (UniFFI/mobile bindings are deprecated)
- Integration tests with Go implementation

## Crates

| Crate | Version |
| --- | --- |
| [`lumina-cli`](https://crates.io/crates/lumina-cli) | [![crates.io lumina-cli](https://img.shields.io/crates/v/lumina-cli)](https://crates.io/crates/lumina-cli) |
| [`lumina-node`](https://crates.io/crates/lumina-node) | [![crates.io lumina-node](https://img.shields.io/crates/v/lumina-node)](https://crates.io/crates/lumina-node) |
| [`lumina-node-uniffi`](https://crates.io/crates/lumina-node-uniffi) | [![crates.io lumina-node-uniffi](https://img.shields.io/crates/v/lumina-node-uniffi)](https://crates.io/crates/lumina-node-uniffi) |
| [`lumina-node-wasm`](https://crates.io/crates/lumina-node-wasm) | [![crates.io lumina-node-wasm](https://img.shields.io/crates/v/lumina-node-wasm)](https://crates.io/crates/lumina-node-wasm) |
| [`celestia-types`](https://crates.io/crates/celestia-types) | [![crates.io celestia-types](https://img.shields.io/crates/v/celestia-types)](https://crates.io/crates/celestia-types) |
| [`celestia-proto`](https://crates.io/crates/celestia-proto) | [![crates.io celestia-proto](https://img.shields.io/crates/v/celestia-proto)](https://crates.io/crates/celestia-proto) |
| [`celestia-rpc`](https://crates.io/crates/celestia-rpc) | [![crates.io celestia-rpc](https://img.shields.io/crates/v/celestia-rpc)](https://crates.io/crates/celestia-rpc) |
| [`celestia-grpc`](https://crates.io/crates/celestia-grpc) | [![crates.io celestia-grpc](https://img.shields.io/crates/v/celestia-grpc)](https://crates.io/crates/celestia-grpc) |
| [`leopard-codec`](https://crates.io/crates/leopard-codec) | [![crates.io leopard-codec](https://img.shields.io/crates/v/leopard-codec)](https://crates.io/crates/leopard-codec) |

## Installing the node

### Installing with cargo

Install the node. Note that currently to serve lumina to run it from the browser, you need to compile `lumina-cli` manually.
```bash
cargo install lumina-cli --locked
```
Run the node
```bash
lumina node --network mocha
```

### Building from source

Install common dependencies

```bash
# install dependencies
sudo apt-get install -y build-essential curl git

# install rust
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# open a new terminal or run
source "$HOME/.cargo/env"

# clone the repository
git clone https://github.com/celestiaorg/lumina
cd lumina

# install lumina
cargo install --path cli
```

### Building wasm-node

To build `lumina-cli` with support for serving wasm-node to browsers, currently
you need to compile wasm node manually. Follow these additional steps:

```bash
# install npm and wasm-pack
sudo apt-get install -y npm
cargo install wasm-pack

# compile lumina to wasm
wasm-pack build node-wasm

# build the local webpage
cd cli/js
npm i && npm run build
cd -

# install lumina-cli
cargo install --path cli --features browser-node
```

## Running the node

### Running the node natively

```bash
# run lumina node
lumina node --network mocha

# check out help for more configuration options
lumina node --help
```

### Serving node-wasm

```bash
# serve lumina node on default localhost:9876
lumina browser

# check out help from more configuration options
lumina browser --help
```

#### WebTransport and Secure Contexts

For security reasons, browsers only allow WebTransport to be used in [Secure Context](https://developer.mozilla.org/en-US/docs/Web/Security/Secure_Contexts). When running Lumina in a browser make sure to access it either locally or over HTTPS.

## Running Go Celestia node for integration

Start a local network with celestia-app v10.2.0-mocha and Fibre running together in the validator container, plus celestia-node v0.34.2-mocha DA nodes. The images copy prebuilt celestia-app and celestia-node binaries from their release images and download the Fibre release archive; no local celestia-app checkout or Go compilation is needed.
```bash
docker compose -f ci/docker-compose.yml up --build --force-recreate -d --wait --wait-timeout 180
# and to stop it
docker compose -f ci/docker-compose.yml down
```
> **Note:**
> You can run more DA nodes by uncommenting/copying the node service definition in `ci/docker-compose.yml` and increasing the validator's `NODE_COUNT` to match the total number of DA nodes.

Fibre is registered on-chain as `localhost:7980` on chain `private` and serves TLS on that address from your host; use `http://localhost:19090` for app gRPC. The validator signing port listens only on container loopback.

Genesis funds `validator-0` and every configured `node-N` account, initializes `1000000000000utia` of Fibre escrow for each, and funds the Fibre module account backing those balances. Only Fibre host registration requires a startup transaction. The addresses and plaintext test keys are in `ci/credentials/`. These are disposable local test accounts. Check provider registration and escrow with:

```bash
docker compose -f ci/docker-compose.yml exec validator celestia-appd query valaddr providers
docker compose -f ci/docker-compose.yml exec validator \
    celestia-appd query fibre escrow-account "$(cat ci/credentials/node-0.addr)"
```

Recreating the containers starts a fresh chain and Fibre store while reusing the test keys.

To get a JWT token for a topped up account:
```bash
export CELESTIA_NODE_AUTH_TOKEN=$(docker compose -f ci/docker-compose.yml exec node-1 celestia bridge auth admin --p2p.network private)
```

Accessing json RPC api with Go `celestia` cli:
```bash
docker compose -f ci/docker-compose.yml exec node-1 \
    celestia blob submit 0x0c204d39600fddd3 '"Hello world"' --token "$CELESTIA_NODE_AUTH_TOKEN" --url http://localhost:26658
```

Extracting blocks for test cases:
```bash
docker compose -f ci/docker-compose.yml exec node-1 \
    celestia header get-by-height 27 --token "$CELESTIA_NODE_AUTH_TOKEN" --url http://localhost:26658 | jq .result
```

## Running integration tests with Celestia node

Make sure you have the Celestia network running inside docker compose from the section above.

Generate authentication tokens
```bash
./tools/gen_auth_tokens.sh
```

Install [Go](https://go.dev/doc/install) 1.24 or newer and libclang. A native `cargo build` or `cargo test` from the repository root
builds `go-leopard`, the test-only wrapper around the Go Reed-Solomon implementation that `leopard-codec` is compared against,
and it needs Go to compile the library and libclang for `bindgen`.

Run tests
```bash
cargo test
```

The JavaScript binding tests are written in TypeScript, import Wasm packages, and run in Chromium, Firefox, and WebKit using Vitest and Playwright.

Install npm and wasm-pack as described in [Building wasm-node](#building-wasm-node), then run:

```bash
npm ci
npx playwright install --with-deps
npm test
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). PR titles must follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
and start the subject with a review level tag (`[high]`, `[medium]`, or `[low]`), e.g. `fix(node): [high] reject invalid headers`.
See [Pull Request Titles](CONTRIBUTING.md#pull-request-titles) for what each level means.

## Frontend

Check out the frontend at [celestiaorg/lumina-front](https://github.com/celestiaorg/lumina-front)

## Contact

Contact us at security@celestia.org
