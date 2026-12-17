package grpc

import (
	"encoding/binary"
	"errors"
	"math/bits"
)

// Base58 alphabet used by Solana public keys and signatures.
const b58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

var (
	errBase58InvalidChar = errors.New("invalid base58 character")
	errBase58Length      = errors.New("invalid decoded length")
	errBase58Overflow    = errors.New("base58 value overflows 32 bytes")
)

var b58DecodeTable = func() [256]int8 {
	var t [256]int8
	for i := range t {
		t[i] = -1
	}
	for i := 0; i < len(b58Alphabet); i++ {
		t[b58Alphabet[i]] = int8(i)
	}
	return t
}()

var b58Pow58 = [10]uint64{
	1,
	58,
	3364,
	195112,
	11316496,
	656356768,
	38068692544,
	2207984167552,
	128063081718016,
	7427658739644928,
}

// decodeBase58_32 decodes a canonical Base58-encoded 32-byte Solana pubkey or
// hash with zero heap allocations. Semantics match solana.PublicKeyFromBase58:
// the decoded byte length (leading '1' zero bytes plus minimal big-endian value
// bytes) must equal exactly 32, and every input byte must be in the Base58 alphabet.
func decodeBase58_32(s string) ([32]byte, error) {
	if len(s) < 32 || len(s) > 44 {
		return [32]byte{}, errBase58Length
	}
	leadingOnes := 0
	for leadingOnes < len(s) && s[leadingOnes] == '1' {
		leadingOnes++
	}
	if leadingOnes == len(s) {
		if leadingOnes == 32 {
			return [32]byte{}, nil
		}
		return [32]byte{}, errBase58Length
	}
	if leadingOnes > 31 {
		return [32]byte{}, errBase58Length
	}

	var w0, w1, w2, w3 uint64
	first := true
	for i := leadingOnes; i < len(s); {
		end := i + 9
		if end > len(s) {
			end = len(s)
		}
		var acc uint64
		for j := i; j < end; j++ {
			d := b58DecodeTable[s[j]]
			if d < 0 {
				return [32]byte{}, errBase58InvalidChar
			}
			acc = acc*58 + uint64(d)
		}
		if first {
			w3 = acc
			first = false
		} else {
			mul := b58Pow58[end-i]
			hi3, lo3 := bits.Mul64(w3, mul)
			lo3, c := bits.Add64(lo3, acc, 0)
			carry := hi3 + c

			hi2, lo2 := bits.Mul64(w2, mul)
			lo2, c = bits.Add64(lo2, carry, 0)
			carry = hi2 + c

			hi1, lo1 := bits.Mul64(w1, mul)
			lo1, c = bits.Add64(lo1, carry, 0)
			carry = hi1 + c

			hi0, lo0 := bits.Mul64(w0, mul)
			lo0, c = bits.Add64(lo0, carry, 0)
			if hi0 != 0 || c != 0 {
				return [32]byte{}, errBase58Overflow
			}
			w0, w1, w2, w3 = lo0, lo1, lo2, lo3
		}
		i = end
	}

	var lzBytes int
	switch {
	case w0 != 0:
		lzBytes = bits.LeadingZeros64(w0) >> 3
	case w1 != 0:
		lzBytes = 8 + (bits.LeadingZeros64(w1) >> 3)
	case w2 != 0:
		lzBytes = 16 + (bits.LeadingZeros64(w2) >> 3)
	case w3 != 0:
		lzBytes = 24 + (bits.LeadingZeros64(w3) >> 3)
	default:
		lzBytes = 32
	}
	if leadingOnes != lzBytes {
		return [32]byte{}, errBase58Length
	}

	var out [32]byte
	binary.BigEndian.PutUint64(out[0:8], w0)
	binary.BigEndian.PutUint64(out[8:16], w1)
	binary.BigEndian.PutUint64(out[16:24], w2)
	binary.BigEndian.PutUint64(out[24:32], w3)
	return out, nil
}

// b58PairTable maps any value in [0, 58^2) = [0, 3364) directly to its two
// Base58 ASCII characters so each base-58^5 limb expands into 5 ASCII bytes
// using only 2 constant-divisor multiplications instead of 5 divisions.
var b58PairTable = func() [58 * 58][2]byte {
	var t [58 * 58][2]byte
	for i := 0; i < 58; i++ {
		for j := 0; j < 58; j++ {
			t[i*58+j] = [2]byte{b58Alphabet[i], b58Alphabet[j]}
		}
	}
	return t
}()

// encodeBase58_32 encodes a fixed 32-byte Solana pubkey/hash into dst with zero
// heap allocations using an unrolled upper-triangular 8x9 constant
// matrix decomposition (2^32 -> 58^5) and a 58^2 ASCII pair table.
// Every column sum + carry is strictly < 2^64 (max 9.80e18 < 1.84e19), and all
// divisors (656356768, 3364) are compile-time constants lowered to shifts/muls.
func encodeBase58_32(dst *[44]byte, in *[32]byte) int {
	w0 := uint64(binary.BigEndian.Uint32(in[0:4]))
	w1 := uint64(binary.BigEndian.Uint32(in[4:8]))
	w2 := uint64(binary.BigEndian.Uint32(in[8:12]))
	w3 := uint64(binary.BigEndian.Uint32(in[12:16]))
	w4 := uint64(binary.BigEndian.Uint32(in[16:20]))
	w5 := uint64(binary.BigEndian.Uint32(in[20:24]))
	w6 := uint64(binary.BigEndian.Uint32(in[24:28]))
	w7 := uint64(binary.BigEndian.Uint32(in[28:32]))

	if (w0 | w1 | w2 | w3 | w4 | w5 | w6 | w7) == 0 {
		for i := 0; i < 32; i++ {
			dst[i] = '1'
		}
		return 32
	}

	// Count leading zero bytes (each becomes '1').
	zeros := 0
	for zeros < 32 && in[zeros] == 0 {
		zeros++
	}

	// Unrolled upper-triangular 8x9 matrix multiply:
	// sum_{i=0..7} w_i * 2^(32*(7-i)) in base 58^5 = 656,356,768.
	const radix = 656356768 // 58^5

	c8 := w0*379377856 + w1*153715680 + w2*289024608 + w3*21339008 + w4*357132832 + w5*410450016 + w6*356826688 + w7
	q := c8 / radix
	d8 := uint32(c8 - q*radix)

	c7 := w0*141436834 + w1*413102373 + w2*247894721 + w3*551597588 + w4*389432875 + w5*537767569 + w6*6 + q
	q = c7 / radix
	d7 := uint32(c7 - q*radix)

	c6 := w0*214625350 + w1*209184527 + w2*294005210 + w3*385795061 + w4*127692781 + w5*42 + q
	q = c6 / radix
	d6 := uint32(c6 - q*radix)

	c5 := w0*605448490 + w1*91512303 + w2*3737691 + w3*324463681 + w4*280 + q
	q = c5 / radix
	d5 := uint32(c5 - q*radix)

	c4 := w0*300156666 + w1*118408823 + w2*486083817 + w3*1833 + q
	q = c4 / radix
	d4 := uint32(c4 - q*radix)

	c3 := w0*437087610 + w1*646269101 + w2*11997 + q
	q = c3 / radix
	d3 := uint32(c3 - q*radix)

	c2 := w0*77223048 + w1*78508 + q
	q = c2 / radix
	d2 := uint32(c2 - q*radix)

	c1 := w0*513735 + q
	q = c1 / radix
	d1 := uint32(c1 - q*radix)

	d0 := uint32(q)

	// Expand the 9 base-58^5 limbs into 45 ASCII bytes using the 58^2 pair table.
	var tmp [45]byte
	const pairRadix = 3364 // 58^2

	// Inline helper expansion for fixed 5-char blocks:
	expand5 := func(off int, v uint32) {
		q1 := v / pairRadix
		r1 := v - q1*pairRadix
		q2 := q1 / pairRadix
		r2 := q1 - q2*pairRadix
		tmp[off] = b58Alphabet[q2]
		p2 := b58PairTable[r2]
		tmp[off+1] = p2[0]
		tmp[off+2] = p2[1]
		p1 := b58PairTable[r1]
		tmp[off+3] = p1[0]
		tmp[off+4] = p1[1]
	}
	expand5(0, d0)
	expand5(5, d1)
	expand5(10, d2)
	expand5(15, d3)
	expand5(20, d4)
	expand5(25, d5)
	expand5(30, d6)
	expand5(35, d7)
	expand5(40, d8)

	// Skip leading '1' (digit 0) chars from tmp, then emit zeros*'1' + significant digits.
	start := 0
	for start < 45 && tmp[start] == '1' {
		start++
	}
	for i := 0; i < zeros; i++ {
		dst[i] = '1'
	}
	n := copy(dst[zeros:], tmp[start:])
	return zeros + n
}
