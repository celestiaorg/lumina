// Benchmarks of klauspost/reedsolomon's leopard, with the shapes of the Rust
// benchmarks in benches/leopard.rs. See benches/README.md.
package bench

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/klauspost/reedsolomon"
)

type shape struct {
	size  int
	label string
	ks    []int
}

var (
	// Celestia shares.
	shares = shape{512, "512B", []int{16, 64, 128, 256, 512}}
	// Large shards, for kernel-bound throughput.
	largeShards = shape{64 * 1024, "64KiB", []int{32, 512}}
)

// The codec rsmt2d's LeoRSCodec (used by celestia-app) creates and caches.
// Its default inversion cache applies up to 64 total shards (k=16 here).
func newCodec(b *testing.B, k int) reedsolomon.Encoder {
	enc, err := reedsolomon.New(k, k, reedsolomon.WithLeopardGF(true))
	if err != nil {
		b.Fatal(err)
	}
	return enc
}

func randomShards(count, size int) [][]byte {
	rng := rand.New(rand.NewSource(int64(count ^ size)))
	shards := make([][]byte, count)
	for i := range shards {
		shards[i] = make([]byte, size)
		rng.Read(shards[i])
	}
	return shards
}

func encodedShards(b *testing.B, enc reedsolomon.Encoder, k, size int) [][]byte {
	shards := append(randomShards(k, size), make([][]byte, k)...)
	for i := k; i < 2*k; i++ {
		shards[i] = make([]byte, size)
	}
	if err := enc.Encode(shards); err != nil {
		b.Fatal(err)
	}
	return shards
}

func benchEncode(b *testing.B, s shape) {
	for _, k := range s.ks {
		b.Run(fmt.Sprintf("%s/k=%d", s.label, k), func(b *testing.B) {
			enc := newCodec(b, k)
			shards := encodedShards(b, enc, k, s.size)
			b.SetBytes(int64(k * s.size))
			for b.Loop() {
				if err := enc.Encode(shards); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// All data shards missing, only parity present, as in lumina's Row::from_raw.
func benchReconstruct(b *testing.B, s shape) {
	for _, k := range s.ks {
		b.Run(fmt.Sprintf("%s/k=%d", s.label, k), func(b *testing.B) {
			enc := newCodec(b, k)
			shards := encodedShards(b, enc, k, s.size)
			b.SetBytes(int64(k * s.size))
			for b.Loop() {
				// nil makes ReconstructData allocate the shards, as leopard-codec does
				for j := 0; j < k; j++ {
					shards[j] = nil
				}
				if err := enc.ReconstructData(shards); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkEncode(b *testing.B) {
	benchEncode(b, shares)
	benchEncode(b, largeShards)
}

func BenchmarkReconstruct(b *testing.B) {
	benchReconstruct(b, shares)
	benchReconstruct(b, largeShards)
}

// Extends a k x k square to 2k x 2k the same way as benches/leopard.rs:
// rows of the original data, then all columns, then rows of the bottom half.
func BenchmarkEDS(b *testing.B) {
	for _, k := range shares.ks {
		b.Run(fmt.Sprintf("%s/k=%d", shares.label, k), func(b *testing.B) {
			enc := newCodec(b, k)
			width := 2 * k
			ods := randomShards(k*k, shares.size)
			// Encoding overwrites the parity shares, so the square is reused across iterations.
			eds := make([][]byte, 0, width*width)
			for r := 0; r < k; r++ {
				eds = append(eds, ods[r*k:(r+1)*k]...)
				for c := 0; c < k; c++ {
					eds = append(eds, make([]byte, shares.size))
				}
			}
			for len(eds) < width*width {
				eds = append(eds, make([]byte, shares.size))
			}
			col := make([][]byte, width)
			b.SetBytes(int64(k * k * shares.size))

			for b.Loop() {
				for r := 0; r < k; r++ {
					if err := enc.Encode(eds[r*width : (r+1)*width]); err != nil {
						b.Fatal(err)
					}
				}
				for c := 0; c < k; c++ {
					for r := 0; r < width; r++ {
						col[r] = eds[r*width+c]
					}
					if err := enc.Encode(col); err != nil {
						b.Fatal(err)
					}
				}
				for r := k; r < width; r++ {
					if err := enc.Encode(eds[r*width : (r+1)*width]); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

// The shape of Fibre in celestia-app, as benches/fibre.rs: 4096 data and 12288 parity
// shards of 32 KiB in the 16-bit field, after celestia-app's BenchmarkLeopardGF16Production
// and BenchmarkLeopardGF16Reconstruct "single" cases. The missing shards keep their memory
// (shard[:0]) as there. reconstruct restores every missing shard, as leopard-codec does;
// reconstruct_data only the data, which is what Fibre calls.
func BenchmarkFibre(b *testing.B) {
	const data, parity, size = 4096, 12288, 32 << 10
	enc, err := reedsolomon.New(data, parity, reedsolomon.WithLeopardGF16(true))
	if err != nil {
		b.Fatal(err)
	}
	shards := reedsolomon.AllocAligned(data+parity, size)
	rng := rand.New(rand.NewSource(1))
	for i := range data {
		rng.Read(shards[i])
	}
	if err := enc.Encode(shards); err != nil {
		b.Fatal(err)
	}

	b.Run("encode", func(b *testing.B) {
		b.SetBytes(data * size)
		for b.Loop() {
			if err := enc.Encode(shards); err != nil {
				b.Fatal(err)
			}
		}
	})

	patterns := []struct {
		name    string
		present []bool
	}{{"parity", make([]bool, data+parity)}, {"random", make([]bool, data+parity)}}
	for i := data; i < 2*data; i++ {
		patterns[0].present[i] = true
	}
	for _, i := range rand.New(rand.NewSource(100)).Perm(data + parity)[:data] {
		patterns[1].present[i] = true
	}

	for _, op := range []string{"reconstruct", "reconstruct_data"} {
		for _, p := range patterns {
			b.Run(op+"/"+p.name, func(b *testing.B) {
				// a copy, so the restored shards don't overwrite the encoded set
				input := reedsolomon.AllocAligned(data+parity, size)
				for i := range input {
					copy(input[i], shards[i])
				}
				in := make([][]byte, data+parity)
				b.SetBytes(data * size)
				for b.Loop() {
					for i, shard := range input {
						if p.present[i] {
							in[i] = shard
						} else {
							in[i] = shard[:0]
						}
					}
					if op == "reconstruct" {
						err = enc.Reconstruct(in)
					} else {
						err = enc.ReconstructData(in)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
