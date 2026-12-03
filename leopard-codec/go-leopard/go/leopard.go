package main

import "C"

import (
	"errors"
	"unsafe"

	"github.com/klauspost/reedsolomon"
)

// keep in sync with the Error enum of the rust wrapper
func errCode(err error) int {
	switch {
	case errors.Is(err, reedsolomon.ErrInvShardNum):
		return 1
	case errors.Is(err, reedsolomon.ErrMaxShardNum):
		return 2
	case errors.Is(err, reedsolomon.ErrInvShardCombo):
		return 3
	case errors.Is(err, reedsolomon.ErrTooFewShards):
		return 4
	case errors.Is(err, reedsolomon.ErrShardNoData):
		return 5
	case errors.Is(err, reedsolomon.ErrShardSize):
		return 6
	case errors.Is(err, reedsolomon.ErrInvalidShardSize):
		return 7
	default:
		return -1
	}
}

func newCodec(data_shards uint, total_shards uint, gf16 uint) (reedsolomon.Encoder, error) {
	opt := reedsolomon.WithLeopardGF(true)
	if gf16 != 0 {
		opt = reedsolomon.WithLeopardGF16(true)
	}
	return reedsolomon.New(int(data_shards), int(total_shards)-int(data_shards), opt)
}

func load(input []*byte, lens []uint) [][]byte {
	shards := make([][]byte, len(input))
	for i := range input {
		if lens[i] != 0 {
			shards[i] = make([]byte, lens[i])
			copy(shards[i], unsafe.Slice(input[i], lens[i]))
		}
	}
	return shards
}

func store(input []*byte, lens []uint, shards [][]byte) {
	for i := range input {
		lens[i] = uint(len(shards[i]))
		copy(unsafe.Slice(input[i], lens[i]), shards[i])
	}
}

//export encode
func encode(ptr **byte, lens_ptr *uint, data_shards uint, total_shards uint, gf16 uint) int {
	input := unsafe.Slice(ptr, total_shards)
	lens := unsafe.Slice(lens_ptr, total_shards)

	codec, err := newCodec(data_shards, total_shards, gf16)
	if err != nil {
		return errCode(err)
	}
	shards := load(input, lens)
	if err := codec.Encode(shards); err != nil {
		return errCode(err)
	}
	store(input, lens, shards)

	return 0
}

// The missing shards are the ones with length 0, they need to have the capacity
// for a shard.
//
//export reconstruct
func reconstruct(ptr **byte, lens_ptr *uint, data_shards uint, total_shards uint, gf16 uint) int {
	input := unsafe.Slice(ptr, total_shards)
	lens := unsafe.Slice(lens_ptr, total_shards)

	codec, err := newCodec(data_shards, total_shards, gf16)
	if err != nil {
		return errCode(err)
	}
	shards := load(input, lens)
	if err := codec.Reconstruct(shards); err != nil {
		return errCode(err)
	}
	store(input, lens, shards)

	return 0
}

func main() {}
