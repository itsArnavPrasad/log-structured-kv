// Package bloom implements a space-efficient probabilistic set membership filter.
//
// The filter uses Kirsch-Mitzenmacher double hashing: given two independent hash
// functions h1 and h2, we derive k virtual hash functions as:
//
//	g_i(x) = (h1(x) + i * h2(x)) mod m,  i = 0 … k-1
//
// This avoids computing k different hash functions while preserving the same
// false-positive probability as using k independent functions. Both h1 and h2
// are computed via FNV-1a (32-bit) with different seeds.
//
// False positive rate at optimal k: p ≈ (1 − e^(−kn/m))^k
// Optimal k: k_opt = (m/n) × ln(2) ≈ 0.693 × (m/n)
//
// At 10 bits/key with optimal k≈7:  FPR ≈ 0.82%
// At  8 bits/key with optimal k≈6:  FPR ≈ 2.15%
// At 12 bits/key with optimal k≈8:  FPR ≈ 0.32%
package bloom

import (
	"encoding/binary"
	"math"
)

// Filter is an in-memory bloom filter backed by a bit array.
// It is not safe for concurrent mutation (Add), but concurrent MayContain
// calls are safe once the filter is built.
type Filter struct {
	bits []uint64 // packed bit array
	k    uint32   // number of hash probes per key
	m    uint32   // total number of bits
}

// New creates a bloom filter sized to hold n expected keys with the given
// bits-per-key setting. A minimum of 1 bit/key and 1 probe is enforced.
func New(n int, bitsPerKey int) *Filter {
	if bitsPerKey < 1 {
		bitsPerKey = 1
	}
	// k_opt = bitsPerKey * ln(2) — rounded to nearest integer, clamped to [1, 30]
	k := uint32(math.Round(float64(bitsPerKey) * math.Log(2)))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	// Round m up to next multiple of 64 so each uint64 word is fully used.
	m := uint32(n * bitsPerKey)
	if m < 64 {
		m = 64
	}
	m = (m + 63) &^ 63 // align to 64-bit boundary
	return &Filter{
		bits: make([]uint64, m/64),
		k:    k,
		m:    m,
	}
}

// Add inserts key into the filter. After this call, MayContain(key) is
// guaranteed to return true.
func (f *Filter) Add(key []byte) {
	h1, h2 := fnv1a(key)
	for i := uint32(0); i < f.k; i++ {
		bit := (h1 + i*h2) % f.m
		f.bits[bit/64] |= 1 << (bit % 64)
	}
}

// MayContain returns true if key might be in the set (could be false positive),
// or false if the key is definitely not in the set.
func (f *Filter) MayContain(key []byte) bool {
	h1, h2 := fnv1a(key)
	for i := uint32(0); i < f.k; i++ {
		bit := (h1 + i*h2) % f.m
		if f.bits[bit/64]&(1<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}

// Encode serializes the filter as: [k uint32 LE][m uint32 LE][bits…].
// The returned slice is self-contained and can be passed to Decode.
func (f *Filter) Encode() []byte {
	out := make([]byte, 8+len(f.bits)*8)
	binary.LittleEndian.PutUint32(out[0:], f.k)
	binary.LittleEndian.PutUint32(out[4:], f.m)
	for i, word := range f.bits {
		binary.LittleEndian.PutUint64(out[8+i*8:], word)
	}
	return out
}

// Decode deserializes a filter produced by Encode.
func Decode(data []byte) (*Filter, error) {
	if len(data) < 8 {
		return nil, errTooShort
	}
	k := binary.LittleEndian.Uint32(data[0:])
	m := binary.LittleEndian.Uint32(data[4:])
	wordCount := int(m / 64)
	if len(data) < 8+wordCount*8 {
		return nil, errTooShort
	}
	bits := make([]uint64, wordCount)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(data[8+i*8:])
	}
	return &Filter{bits: bits, k: k, m: m}, nil
}

// NumBits returns the total number of bits in the filter.
func (f *Filter) NumBits() int { return int(f.m) }

// NumProbes returns k, the number of hash probes per lookup.
func (f *Filter) NumProbes() int { return int(f.k) }

// fnv1a computes two 32-bit FNV-1a hashes of key using different primes as seeds.
// We use the standard FNV-1a for h1 and a seeded variant (XOR seed first) for h2.
// Both values are returned as uint32 for use in Kirsch-Mitzenmacher.
func fnv1a(key []byte) (h1, h2 uint32) {
	const (
		prime32 = 16777619
		offset32 = 2166136261
		seed2    = 0xdeadbeef // arbitrary second seed
	)
	h1 = offset32
	h2 = offset32 ^ seed2
	for _, b := range key {
		h1 = (h1 ^ uint32(b)) * prime32
		h2 = (h2 ^ uint32(b)) * prime32
	}
	return h1, h2
}

// TheoreticalFPR returns the theoretical false positive rate for the given
// bits-per-key setting at optimal k.
//
// The formula is: p = (1 − e^(−k_opt × n/m))^k_opt = (1 − e^(−ln 2))^k_opt ≈ (0.5)^k_opt
//
// At common settings:
//
//	6 bits/key  → k=4,  FPR ≈ 6.25%
//	8 bits/key  → k=6,  FPR ≈ 2.15%
//	10 bits/key → k=7,  FPR ≈ 0.82%
//	12 bits/key → k=8,  FPR ≈ 0.32%
//	16 bits/key → k=11, FPR ≈ 0.05%
//
// These are theoretical minima; empirical rates are within ~1.5× of theoretical
// for n ≥ 10,000 due to birthday-paradox effects at small sample sizes.
func TheoreticalFPR(bitsPerKey int) float64 {
	k := math.Round(float64(bitsPerKey) * math.Log(2))
	// At exactly optimal k, the occupancy per bit ≈ ln(2), so FPR = (1-e^(-ln2))^k = 0.5^k
	return math.Pow(0.5, k)
}

// errTooShort is returned by Decode when the input is malformed.
var errTooShort = bloomError("bloom: encoded data too short")

type bloomError string

func (e bloomError) Error() string { return string(e) }
