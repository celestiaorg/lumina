# Benchmarks

The shapes follow how [lumina](https://github.com/celestiaorg/lumina) uses the codec: rows of `k` data and `k` parity shards of 512 bytes (a Celestia share), where `k` is the original data square width. Up to `k = 128` (256 total shards) the 8-bit field is used, above it the 16-bit one.

## Running

```sh
# encode, reconstruct and data square extension, against reed-solomon-simd
cargo bench --bench leopard

# GF(2^8) / GF(2^16) multiplication and xor kernels
cargo bench --features bench-internals --bench kernels

# one number to track across optimisation work: geomean_ms, about 20 s
cargo bench --bench campaign

# celestia-app's Fibre shape, 4096 + 12288 shards of 32 KiB: holds about 1.5 GiB, a few minutes
cargo bench --bench fibre

# klauspost/reedsolomon (used by celestia-app through rsmt2d), the same shapes except reconstruct_one
cd go-leopard/go && go test -run '^$' -bench . -benchmem ./bench
```

Go names the benchmarks `Encode/512B/k=16` where the Rust ones are `encode/512B/leopard-codec/k=16`.

A filter after `--` selects benchmarks, e.g. `cargo bench --bench leopard -- 'encode/512B'`. Add `--quick` for a fast, rough run.

To compare a change, save a baseline before it and compare after it:

```sh
cargo bench --bench leopard -- --save-baseline before
# apply the change
cargo bench --bench leopard -- --baseline before
```

## What is measured

| group | what |
|---|---|
| `encode/512B` | parity of one row of `k` shares |
| `reconstruct/512B` | all `k` data shares of a row missing, only parity present (lumina's `Row::from_raw`) |
| `reconstruct_one/512B` | a single data share missing, showing the per-call cost independent of the amount of erasures |
| `eds/512B` | extending a `k x k` square to `2k x 2k`: the `3k` encode calls of lumina's `ExtendedDataSquare::from_ods`, on a preallocated square (allocating the shares is not timed) |
| `encode/64KiB`, `reconstruct/64KiB` | large shards, where the multiplication kernels dominate over per-call overhead |
| `fibre/encode`, `fibre/reconstruct/parity`, `fibre/reconstruct/random` | celestia-app's Fibre: 4096 data and 12288 parity shards of 32 KiB in the 16-bit field, as its `BenchmarkLeopardGF16Production` and `BenchmarkLeopardGF16Reconstruct` "single" cases. Reconstruct has 4096 shards present, the first 4096 parity shards or a random choice. The missing shards keep their memory, as celestia-app passes `shard[:0]`, so the timed call doesn't allocate. leopard-codec restores all 12288 missing shards; Go's `Fibre/reconstruct` does the same, `Fibre/reconstruct_data` (what Fibre calls) only the data, and reed-solomon-simd only the data |
| `kernels` | single kernel calls over 512 B and 64 KiB buffers, with the multiplier prepared outside the timed call |
| `campaign` | without criterion: the median of `eds/512B` at `k = 128, 256, 512` (9, 5 and 3 runs) and of `reconstruct/512B` at `k = 128, 512`, in ms, and their geometric mean `geomean_ms`. Each component weighs the same in it, so a 5% change of one component moves it by about 1%. Compare it only between runs on the same machine. |

Throughput counts only the original data bytes (`k * shard size`, `k * k * 512` for `eds`), the same as rsema1d. klauspost's and reed-solomon-simd's own benchmarks also count the parity bytes, so their reported throughput is about twice as high for the same speed.

Caveats:

- All benchmarks are single threaded. klauspost's leopard does not split work across goroutines.
- reed-solomon-simd's `ReedSolomonEncoder` and `ReedSolomonDecoder` are created once outside the timed loop and reused: each iteration copies the input shards into them and leaves the output in their work buffer. leopard-codec's encode writes into the same parity buffers each time.
- The Go codec is created once outside the timed loop, as rsmt2d caches it. Up to 64 total shards (`k = 16`) its default inversion cache then skips recomputing the error locator for the repeated erasure pattern, which made `Reconstruct/512B/k=16` about 13% faster when measured. leopard-codec has no such cache.
- The 16-bit field lookup tables are built lazily on first use; the warm-up excludes that one-time cost.
- The `eds` benchmark at `k = 512` holds a 512 MiB square, `fibre` about 1.5 GiB.

rsema1d's (lumina and celestia-app) equal-parity shapes are covered by the reed-solomon-simd and Go columns.
